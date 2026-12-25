use std::sync::{Arc, Mutex, OnceLock};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Instant;
use crossbeam_channel::{unbounded, Receiver, Sender};
use crate::catch;
use crate::sdk_proxy::proxy::{IdTransform, ID_TRANSFORM_TTL, TIMING_TRACKER};
use crate::serialization::command::Command;
use crate::serialization::lynx_commands::base_lynx_command::LynxCommand;
use crate::serialization::packet::Packet;

fn is_bulk_read_response(pack: &Packet) -> bool {
    matches!(
        &pack.payload_data,
        Command::LynxCommand(cmd) if matches!(cmd.command, LynxCommand::LynxGetBulkDataResponse(_))
    )
}

fn is_bulk_read_command(pack: &Packet) -> bool {
    matches!(
        &pack.payload_data,
        Command::LynxCommand(cmd) if matches!(cmd.command, LynxCommand::LynxGetBulkDataCommand(_))
    )
}

/// Match an incoming wire packet against pending SDK `IdTransform`s.
///
/// Enforces:
/// 1. TTL expiry (`ID_TRANSFORM_TTL`) so orphaned SDK entries cannot linger across a `u8` counter wrap.
/// 2. Hub address equality (`x.old_pack.dest_module_addr == incoming.src_module_addr`) so an
///    orphaned Expansion Hub (`mod=2`) request can never steal a Control Hub (`mod=173`) response.
/// 3. Bulk-read response compatibility check so a `LynxGetBulkDataResponse` (`0x9000`) is never
///    handed to a non-bulk SDK command (e.g., `LynxSetServoPulseWidth`).
pub(crate) fn take_matching_transform(
    packets: &mut Vec<IdTransform>,
    incoming: &Packet,
    now: Instant,
) -> Option<IdTransform> {
    packets.retain(|t| now.saturating_duration_since(t.sent_time) < ID_TRANSFORM_TTL);
    let idx = packets.iter().position(|x| {
        x.new_id == incoming.reference_number
            && x.old_pack.dest_module_addr == incoming.src_module_addr
    })?;
    if is_bulk_read_response(incoming) && !is_bulk_read_command(&packets[idx].old_pack) {
        let stale = packets.remove(idx);
        log::warn!(
            "read_proxy: refusing to route LynxGetBulkDataResponse (src={}, ref={}) to non-bulk SDK command {} (old_id={}); dropped stale transform",
            incoming.src_module_addr,
            incoming.reference_number,
            stale.old_pack.payload_data,
            stale.old_id,
        );
        return None;
    }
    Some(packets.remove(idx))
}

/**
 * First returned is for regular reads. Second is to be read by ftc sdk
 */
pub fn generate_read_sdk_proxy(
    to_read: Receiver<Packet>,
    packets_to_watch: Arc<Mutex<Vec<IdTransform>>>,
    running: &'static AtomicBool,
    id: u8
) -> (Receiver<Packet>, Receiver<Packet>, Sender<Packet>) {
    log::info!("starting read proxy thread... {}", id);
    let (regular_read_sender, regular_read_receiver) = unbounded::<Packet>();
    let (ftcsdk_read_sender, ftcsdk_read_receiver) = unbounded::<Packet>();
    let sdk_receive_input = ftcsdk_read_sender.clone();
    thread::spawn(move || {
        catch(move || {
            let regular_read_sender = regular_read_sender.clone();
            let mut first = true;
            let mut first_packet = None;
            let mut had_second_packet = false;
            while running.load(Ordering::SeqCst) {
                let mut d = to_read.recv().expect(&format!("couldn't read from channel {}", id));
                if let Command::QueryInterfaceResponse(_) = &d.payload_data && has_interface_query() {
                    log::info!("Got query interface response data! Writing directly to our code! {}", id);
                    regular_read_sender.send(d).expect("could not send on QIR");
                    continue;
                }
                if first {
                    log::info!("received first packet. not overwriting. {}", id);
                    first_packet = Some(d.clone());
                    first = false;
                    ftcsdk_read_sender.send(d).expect("could not send first packet");
                    continue;
                }
                if !had_second_packet {
                    let val = first_packet.as_ref().expect("firstpacket null?");
                    if *val == d {
                        log::info!("haven't received a different packet yet! reading normally... {}", id);
                        ftcsdk_read_sender.send(d).expect("could not send on ftcscksender"); //if we haven't received another packet, they are still looking for this one and we should keep sending it
                        continue;
                    } else {
                        log::info!("finally received second packet in read proxy! {}", id);
                        had_second_packet = true; //continue!
                    }
                }
                let reference = {
                    let mut lock = packets_to_watch.lock().unwrap_or_else(|e| e.into_inner());
                    log::trace!(
                        "read: searching for packet src {} ref num {} in list. (len {})",
                        d.src_module_addr,
                        d.reference_number,
                        lock.len()
                    );
                    take_matching_transform(&mut lock, &d, Instant::now())
                };
                //so we're choosing which one to use, pretty much
                match reference {
                    None => {
                        log::trace!(
                            "forwarding message from proxy to our code id:{},cmd:{}",
                            d.reference_number,
                            d.payload_data
                        );
                        regular_read_sender.send(d).expect("regular_read_sender detached");
                    }
                    Some(transform) => {
                        TIMING_TRACKER.update(transform.sent_time.elapsed());
                        log::trace!(
                            "forwarding message from proxy to ftc old_id:{}, cmd:{}",
                            transform.old_id,
                            d.payload_data
                        );
                        d.message_number = transform.old_id; //TODO: again, is this a good idea? idk what msg # does for sdk
                        d.reference_number = transform.old_id;
                        Command::log_pack_id(d.reference_number, &transform.old_pack, &d);
                        ftcsdk_read_sender.send(d).expect("ftcsdk_read_sender detached");
                    }
                }
            }
        }, "Read Sdk Proxy Method");
    });
    (regular_read_receiver, ftcsdk_read_receiver, sdk_receive_input)
}
static INTERFACE_QUERY_TRACKER: OnceLock<(Sender<()>, Receiver<()>)> = OnceLock::new();
fn get_interface_query_tracker() -> &'static (Sender<()>, Receiver<()>) {
    INTERFACE_QUERY_TRACKER.get_or_init(|| unbounded())
}
pub fn ask_for_interface_query() {
    get_interface_query_tracker().0.send(()).unwrap();
}
fn has_interface_query() -> bool {
    get_interface_query_tracker().1.try_recv().is_ok()
}

#[cfg(test)]
mod id_transform_tests {
    use super::*;
    use std::time::Duration;
    use crate::sdk_proxy::proxy::{clear_wire_ref_in_list, push_id_transform};
    use crate::serialization::command_utils::{Module, ModuleType};
    use crate::serialization::commands::AckData;
    use crate::serialization::lynx_commands::base_lynx_command::LynxCommandData;
    use crate::serialization::lynx_commands::lynx_commands::{
        LynxGetBulkDataCommandData, LynxGetBulkDataResponseData,
        LynxSetServoPulseWidthCommandData, MotorData,
    };

    fn test_module(addr: u8) -> &'static Module {
        static M2: OnceLock<Module> = OnceLock::new();
        static M173: OnceLock<Module> = OnceLock::new();
        let lock = if addr == 2 { &M2 } else { &M173 };
        lock.get_or_init(|| Module {
            module_addr: addr,
            module_name: "LYNX/DEKA".to_string(),
            number_command_first: 4096,
            number_of_commands: 54,
            is_parent: addr == 173,
            module_type: ModuleType::Lynx,
        })
    }

    fn servo_cmd(dest: u8, old_id: u8) -> Packet {
        let cmd = Command::LynxCommand(LynxCommandData {
            module: test_module(dest),
            command: LynxCommand::LynxSetServoPulseWidthCommand(
                LynxSetServoPulseWidthCommandData { servo: 4, pulse_width: 1188 },
            ),
        });
        Packet::new_full(cmd, dest, 0, 0, old_id)
    }

    fn bulk_cmd(dest: u8, old_id: u8) -> Packet {
        let cmd = Command::LynxCommand(LynxCommandData {
            module: test_module(dest),
            command: LynxCommand::LynxGetBulkDataCommand(LynxGetBulkDataCommandData {}),
        });
        Packet::new_full(cmd, dest, 0, 0, old_id)
    }

    fn bulk_resp(src: u8, ref_num: u8) -> Packet {
        let data = LynxGetBulkDataResponseData {
            digital_inputs: 0,
            motor_status: 0,
            motors: [MotorData::random(), MotorData::random(), MotorData::random(), MotorData::random()],
            analog: [0, 0, 0, 0],
        };
        let cmd = Command::LynxCommand(LynxCommandData {
            module: test_module(src),
            command: LynxCommand::LynxGetBulkDataResponse(data),
        });
        Packet::new_full(cmd, 0, src, ref_num, 1)
    }

    fn ack_resp(src: u8, ref_num: u8) -> Packet {
        Packet::new_full(Command::Ack(AckData { attention_required: false }), 0, src, ref_num, 1)
    }

    fn make_transform(old_pack: Packet, new_id: u8, sent_time: Instant) -> IdTransform {
        IdTransform {
            old_id: old_pack.message_number,
            new_id,
            old_pack_id: old_pack.packet_id,
            old_pack,
            sent_time,
        }
    }

    #[test]
    fn cross_hub_orphan_cannot_steal_control_hub_bulk_read() {
        let now = Instant::now();
        let mut list = vec![];
        // Exact Run 17/26 bug: orphaned Expansion Hub (mod=2) servo write using wire ref 42.
        push_id_transform(&mut list, make_transform(servo_cmd(2, 20), 42, now), now);

        // Control Hub (src=173) bulk-read response arrives with wrapped wire ref 42.
        let chub_br = bulk_resp(173, 42);
        assert!(take_matching_transform(&mut list, &chub_br, now + Duration::from_millis(5)).is_none());
        // The mod=2 entry is still intact if its real mod=2 ACK arrives in time.
        assert_eq!(list.len(), 1);
        let matched = take_matching_transform(&mut list, &ack_resp(2, 42), now + Duration::from_millis(6));
        assert_eq!(matched.unwrap().old_id, 20);
        assert!(list.is_empty());
    }

    #[test]
    fn same_hub_non_bulk_command_cannot_steal_bulk_read_response() {
        let now = Instant::now();
        let mut list = vec![];
        push_id_transform(&mut list, make_transform(servo_cmd(173, 7), 42, now), now);

        let chub_br = bulk_resp(173, 42);
        assert!(take_matching_transform(&mut list, &chub_br, now + Duration::from_millis(5)).is_none());
        // Stale mismatched transform was discarded.
        assert!(list.is_empty());
    }

    #[test]
    fn same_hub_bulk_read_command_matches_bulk_read_response() {
        let now = Instant::now();
        let mut list = vec![];
        push_id_transform(&mut list, make_transform(bulk_cmd(2, 159), 42, now), now);

        let matched = take_matching_transform(&mut list, &bulk_resp(2, 42), now + Duration::from_millis(5));
        assert_eq!(matched.unwrap().old_id, 159);
    }

    #[test]
    fn retransmit_evicts_same_hub_old_id_without_affecting_other_hub() {
        let now = Instant::now();
        let mut list = vec![];
        push_id_transform(&mut list, make_transform(servo_cmd(2, 20), 42, now), now);
        push_id_transform(&mut list, make_transform(servo_cmd(173, 20), 50, now), now);

        // SDK retransmits (mod=2, old_id=20) with fresh wire id 43 at t+100ms.
        let t1 = now + Duration::from_millis(100);
        push_id_transform(&mut list, make_transform(servo_cmd(2, 20), 43, t1), t1);

        assert_eq!(list.len(), 2);
        assert!(list.iter().all(|t| !(t.old_pack.dest_module_addr == 2 && t.new_id == 42)));
        assert!(list.iter().any(|t| t.old_pack.dest_module_addr == 2 && t.new_id == 43));
        assert!(list.iter().any(|t| t.old_pack.dest_module_addr == 173 && t.new_id == 50));
    }

    #[test]
    fn ttl_expires_orphaned_entries_before_wrap() {
        let now = Instant::now();
        let mut list = vec![];
        push_id_transform(&mut list, make_transform(bulk_cmd(173, 9), 42, now), now);

        let after_ttl = now + ID_TRANSFORM_TTL + Duration::from_millis(1);
        assert!(take_matching_transform(&mut list, &bulk_resp(173, 42), after_ttl).is_none());
        assert!(list.is_empty());
    }

    #[test]
    fn clear_wire_ref_evicts_only_matching_hub_and_ref() {
        let now = Instant::now();
        let mut list = vec![];
        push_id_transform(&mut list, make_transform(bulk_cmd(173, 9), 42, now), now);
        push_id_transform(&mut list, make_transform(bulk_cmd(2, 11), 42, now), now);

        // Blaze allocates wire ref 42 on Control Hub (173): only mod=173 entry is cleared.
        clear_wire_ref_in_list(&mut list, 173, 42);
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].old_pack.dest_module_addr, 2);
    }
}