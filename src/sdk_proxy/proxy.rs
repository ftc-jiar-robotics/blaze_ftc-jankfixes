use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::thread::sleep;
use std::time::{Duration, Instant};
use crossbeam_channel::{unbounded, Receiver, Sender};
use crate::control::hardware::LynxHub;
use crate::control::robot::{Interceptor, Robot};
use crate::sdk_proxy::read_proxy::generate_read_sdk_proxy;
use crate::sdk_proxy::send_proxy::{generate_write_sdk_proxy, register_packet, MessageList};
use crate::serialization::packet::{Packet, Packets};
use crate::threads::timing_analyzer::TimingAnalyzer;

/// Maximum lifetime of an unmatched SDK IdTransform entry.
/// FTC SDK retransmits after 100 ms, while Blaze's 1-byte wire message counter wraps
/// in ~190-250 ms at 500 Hz Control Hub bulk reads; expiring at 150 ms prevents stale
/// SDK entries from surviving into the next wrap cycle.
pub(crate) const ID_TRANSFORM_TTL: Duration = Duration::from_millis(150);

pub static TIMING_TRACKER: LazyLock<TimingAnalyzer> = LazyLock::new(|| TimingAnalyzer::new());
pub struct Proxy {
    running: &'static AtomicBool,
    /**
     * This is the channel that the sdk should send into
     */
    sdk_send: Sender<Packet>,
    /**
     * This is the channel that the sdk should read from
     */
    sdk_receive: Receiver<Packet>,
    /**
     * this sends to sdk_receive. have fun!
     */
    sdk_receive_input: Sender<Packet>,
    sdk_buffer: (Sender<u8>, Receiver<u8>),
    sdk_has_received: AtomicBool,
    ftc_packets: Arc<Mutex<Vec<IdTransform>>>,
    /**
     * these are called for input packets. They can return None to stop a packet. They can also
     * return mutated packets
     */
    interceptors: Mutex<Vec<Box<dyn Interceptor>>>,
    pub message_list: Arc<MessageList>,
}
impl Proxy {
    pub fn new(direct_send: Sender<Packets>, direct_receive: Receiver<Packet>, running: &'static AtomicBool, id: u8) -> (Sender<Packets>, Receiver<Packet>, Proxy) {
        let ftc_packets = Arc::new(Mutex::new(Vec::with_capacity(5)));
        let (send, sdk_send, message_list) = generate_write_sdk_proxy(direct_send, ftc_packets.clone(), running, id);
        let (receive, sdk_receive, sdk_receive_input) = generate_read_sdk_proxy(direct_receive, ftc_packets.clone(), running, id);
        (send, receive, Proxy {
            running,
            sdk_send,
            sdk_receive,
            sdk_receive_input,
            sdk_buffer: unbounded(),
            sdk_has_received: AtomicBool::new(false),
            ftc_packets,
            interceptors: Mutex::new(vec![]),
            message_list
        })
    }
    ///returns whether the packet was actually sent
    pub fn write(&self, packet: Packet, wait: Option<&'static LynxHub>) -> bool {
        log::trace!("data from java received! ref num:{}", packet.reference_number);
        let mut packet = Some(packet);
        {
            // BIOBUZZ FIX: recover from poisoning and drop the guard before blocking on RS485 / sending,
            // so a failure here can never poison the interceptor list for every later SDK write.
            let mut lock = self.interceptors.lock().unwrap_or_else(|e| e.into_inner());
            for interceptor in lock.iter_mut() {
                if let Some(pack) = packet {
                    //this may return None and swallow the packet
                    packet = interceptor.intercept(pack, &self.sdk_receive_input);
                } else { continue; }
            }
        }
        if let Some(mut pack) = packet {
            // BIOBUZZ FIX: acquire the RS485 gate *before* allocating the wire message number,
            // rewrite + register the IdTransform here, and arm the gate with the exact wire
            // `new_id` *before* placing the packet on the send channel. That eliminates the race
            // where a fast RS485 reply arrived before arming, and lets `read_proxy` match strictly
            // on `(dest_module_addr, new_id)`.
            let rs_gen = wait.and_then(|hub| hub.rs485_acquire(&pack));
            let dest = pack.dest_module_addr;
            let new_id = register_packet(&self.message_list);
            let now = Instant::now();
            let transform = IdTransform {
                old_id: pack.message_number,
                new_id,
                old_pack_id: pack.packet_id,
                old_pack: pack.clone(),
                sent_time: now,
            };
            log::trace!(
                "rewriting ftc packet: dest:{}, old ref:{}, old id:{}, new ref:{}",
                dest,
                pack.reference_number,
                pack.message_number,
                transform.new_id
            );
            pack.reference_number = new_id;
            pack.message_number = new_id;
            pack.checksum = pack.checksum();
            {
                let mut lock = self.ftc_packets.lock().unwrap_or_else(|e| e.into_inner());
                push_id_transform(&mut lock, transform, now);
            }
            if let Some(hub) = wait {
                hub.rs485_arm(rs_gen, new_id, &pack);
            }
            if let Err(e) = self.sdk_send.send(pack) {
                // write proxy thread is gone. Clean up reservations and behave like a lost packet.
                if let Some(hub) = wait {
                    hub.rs485_cancel(rs_gen);
                }
                self.clear_wire_ref(dest, new_id);
                log::error!("sdk write proxy gone ({:?}); dropping SDK packet", e);
                return false;
            }
            true
        } else { false }
    }
    /// Evict any stale SDK `IdTransform` for `(module_addr, new_id)` when Blaze allocates
    /// `new_id` for an internal packet on `module_addr`.
    pub(crate) fn clear_wire_ref(&self, module_addr: u8, new_id: u8) {
        let mut lock = self.ftc_packets.lock().unwrap_or_else(|e| e.into_inner());
        clear_wire_ref_in_list(&mut lock, module_addr, new_id);
    }
    pub fn read(&self, len: usize) -> Vec<u8> {
        let usable = &self.sdk_receive;
        let rx = &self.sdk_buffer.1;
        let tx = &self.sdk_buffer.0;

        if rx.is_empty() {
            log::trace!("waiting on packet for ftc!");
            let mut data = match usable.recv() {
                Ok(it) => it,
                Err(it) => {
                    log::error!("error waiting for ftc data: {}", it);
                    sleep(Duration::new(1, 0));
                    panic!("error waiting for ftc data: {}", it)
                }
            };
            data.checksum = data.checksum();
            let id = data.packet_id;
            let data: Vec<u8> = data.into();
            log::trace!("got packet for ftc in proxy! p id:{}, len:{}", id, data.len());
            data.into_iter().for_each(|x| tx.send(x).unwrap());
        }

        //this is horribly hacky. The packets become misaligned here because they assume that the frame bytes
        //are actually the number of bytes to read because, well, they just read the frame bytes from the real stream.
        //It has to do with when we are able to switch out the streams and what they've already read.
        //so we drop the first 4 bytes. They think they're already locked so they've seen the length because
        //when they're locked they read 4 to get frame bytes and length
        if !self.sdk_has_received.load(Ordering::SeqCst) {
            log::info!("READ - first read! len asked for {}", len);
            if len == 1 {
                log::info!("READ - evidently FTC reader not locked, not dropping data")
            } else if len == 2 {
                //This should never happen. if they are locked they ask for 4 bytes. just covering bases
                log::info!(
                    "READ - FTC reader status uncertain. Giving packet length since that will force reread if they were looking for frame bytes I think."
                );
                for i in 0..2 {
                    let i = rx.recv().unwrap();
                    log::info!("dropping byte: {}", i);
                }
            } else {
                for i in 0..4 {
                    let i = rx.recv().unwrap();
                    log::info!("dropping byte: {}", i);
                }
            }
            self.sdk_has_received.store(true, Ordering::SeqCst);
        }

        let mut temp: Vec<u8> = vec![];
        while temp.len() < len && !rx.is_empty() {
            temp.push(rx.recv().unwrap())
        }

        temp
    }
    pub(crate) fn add_interceptor(&self, interceptor: Box<dyn Interceptor>) {
        self.interceptors.lock().unwrap_or_else(|e| e.into_inner()).push(interceptor);
    }
    pub(crate) fn remove_interceptors(&self) {
        self.interceptors.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
}
impl Debug for Proxy {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "PROXY")
    }
}
#[derive(Clone, Debug)]
pub struct IdTransform {
    pub old_id: u8,
    pub new_id: u8,
    pub old_pack_id: u16,
    pub old_pack: Packet,
    pub sent_time: Instant
}

/// Insert a new SDK `IdTransform`, pruning expired entries and replacing any earlier
/// entry on the same destination hub that shares either the same wire `new_id` or the
/// same SDK `old_id` (e.g., when FTC SDK retransmits after 100 ms).
pub(crate) fn push_id_transform(list: &mut Vec<IdTransform>, transform: IdTransform, now: Instant) {
    let dest = transform.old_pack.dest_module_addr;
    list.retain(|t| {
        now.saturating_duration_since(t.sent_time) < ID_TRANSFORM_TTL
            && !(t.old_pack.dest_module_addr == dest
                && (t.new_id == transform.new_id || t.old_id == transform.old_id))
    });
    list.push(transform);
}

pub(crate) fn clear_wire_ref_in_list(list: &mut Vec<IdTransform>, module_addr: u8, new_id: u8) {
    list.retain(|t| !(t.new_id == new_id && t.old_pack.dest_module_addr == module_addr));
}