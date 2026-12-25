use std::cmp::PartialEq;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicU8, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};
use crossbeam_channel::{Receiver, Sender};
use crate::control::hardware::Direction::{Backwards, Forwards};
use crate::sdk_proxy::proxy::Proxy;
use crate::serialization::command::Command::LynxCommand;
use crate::serialization::command_utils::Module;
use crate::serialization::lynx_commands::base_lynx_command::LynxCommand::{LynxGetBulkDataCommand, LynxGetBulkDataResponse, LynxSetMotorChannelModeCommand, LynxSetMotorPowerCommand, LynxSetServoPulseWidthCommand};
use crate::serialization::lynx_commands::base_lynx_command::LynxCommandData;
use crate::serialization::lynx_commands::lynx_commands::{DcMotorRunMode, DcMotorZeroPowerBehavior, LynxGetBulkDataCommandData, LynxGetBulkDataResponseData, LynxSetMotorChannelModeCommandData, LynxSetMotorPowerCommandData, LynxSetServoPulseWidthCommandData};
use crate::serialization::packet::{Packet, Packets};
use crate::{HUB_0, HUB_1};
use crate::sdk_proxy::send_proxy::register_packet;
use crate::sdk_proxy::send_proxy::register_packets;
use crate::serialization::command::Command;

///this should be on by default, it represents whether we do motor power caching or not.
/// it should only be turned off for debugging purposes, where you want to test worst-case timing
pub static DO_MOTOR_CACHING: AtomicBool = AtomicBool::new(true);
pub static MOTOR_CACHING_THRESHOLD: AtomicU32 = AtomicU32::new(50);
type Data = LynxGetBulkDataResponseData;
/// Maximum time a sender waits on the RS485 bus for a reply to the currently
/// outstanding packet before logging a lockout timeout and taking the bus.
pub(crate) const RS485_LOCKOUT_TIMEOUT: Duration = Duration::from_millis(25);

/// Serializes half-duplex RS485 transactions to an Expansion Hub by tracking the
/// exact wire `message_number` currently awaiting a reply. Late or unsolicited
/// responses from an earlier timed-out packet do NOT release the bus prematurely.
#[derive(Debug)]
pub(crate) struct Rs485Gate {
    state: Mutex<Rs485State>,
    cv: Condvar,
}

#[derive(Debug)]
struct Rs485State {
    busy: bool,
    outstanding_msg: Option<u8>,
    generation: u64,
    since: Instant,
    last_packet: (Packet, Instant),
    last_packet_rec: (Packet, Instant),
}

impl Rs485Gate {
    pub(crate) fn new() -> Self {
        let now = Instant::now();
        Self {
            state: Mutex::new(Rs485State {
                busy: false,
                outstanding_msg: None,
                generation: 0,
                since: now,
                last_packet: (Packet::null(), now),
                last_packet_rec: (Packet::null(), now),
            }),
            cv: Condvar::new(),
        }
    }

    /// Wait until the RS485 bus is idle (or the current transaction exceeds `timeout`),
    /// then reserve the bus and return a generation token.
    ///
    /// If `arm_msg` is `Some(msg)`, the gate is immediately armed for that wire
    /// `message_number`. Otherwise the caller must call `arm(gen, msg, pack)` before
    /// placing bytes on the wire (or `cancel(gen)` if sending fails).
    pub(crate) fn acquire(&self, us: &Packet, arm_msg: Option<u8>, timeout: Duration) -> u64 {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while st.busy {
            let elapsed = st.since.elapsed();
            if elapsed >= timeout {
                log::info!(
                    "RS485 lockout: msg {:?} timed out after {} ms; us: {}, last packet: {}, last rec: {} ({} ms ago)",
                    st.outstanding_msg,
                    elapsed.as_millis(),
                    us,
                    st.last_packet.0,
                    st.last_packet_rec.0,
                    st.last_packet_rec.1.elapsed().as_millis(),
                );
                break;
            }
            let remaining = timeout.saturating_sub(elapsed);
            let (guard, _) = self
                .cv
                .wait_timeout(st, remaining)
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
        }
        let now = Instant::now();
        st.busy = true;
        st.outstanding_msg = arm_msg;
        st.generation = st.generation.wrapping_add(1);
        st.since = now;
        if arm_msg.is_some() {
            st.last_packet = (us.clone(), now);
        }
        st.generation
    }

    /// Arm a previously acquired reservation with the final wire `message_number`
    /// right before handing the packet to the serial write thread.
    pub(crate) fn arm(&self, generation: u64, msg_num: u8, pack: &Packet) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.generation == generation && st.busy {
            log::trace!("rs485: arm(gen={}, msg={})", generation, msg_num);
            let now = Instant::now();
            st.outstanding_msg = Some(msg_num);
            st.since = now;
            st.last_packet = (pack.clone(), now);
        }
    }

    /// Release a reservation (e.g., if sending failed before hitting the wire).
    pub(crate) fn cancel(&self, generation: u64) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.generation == generation && st.busy {
            st.busy = false;
            st.outstanding_msg = None;
            self.cv.notify_one();
        }
    }

    /// Release the gate if `msg_num` is the currently armed outstanding packet.
    #[allow(dead_code)]
    pub(crate) fn cancel_msg(&self, msg_num: u8) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.busy && st.outstanding_msg == Some(msg_num) {
            st.busy = false;
            st.outstanding_msg = None;
            self.cv.notify_one();
        }
    }

    /// Notify the gate of a packet received from this RS485 hub.
    /// Returns `true` if `pack.reference_number` matched the outstanding request and
    /// released the bus; returns `false` for late or unsolicited packets.
    pub(crate) fn notify_receive(&self, pack: &Packet) -> bool {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.last_packet_rec = (pack.clone(), Instant::now());
        if st.busy && st.outstanding_msg == Some(pack.reference_number) {
            log::trace!("rs485: response ref:{} matched outstanding", pack.reference_number);
            st.busy = false;
            st.outstanding_msg = None;
            self.cv.notify_one();
            true
        } else {
            log::debug!(
                "rs485: response ref:{} matches no outstanding packet ({:?}) (late or unsolicited)",
                pack.reference_number,
                st.outstanding_msg,
            );
            false
        }
    }
}

#[derive(Debug)]
pub struct LynxHub {
    pub module: Module,
    last_motor_powers: [AtomicI32; 4],
    ///true = forward
    motor_directions: [AtomicBool; 4],
    motor_zero_power_behaviors: [AtomicU8; 4],
    motor_modes: [AtomicU8; 4],
    pub(crate) is_over_rs: Option<Rs485Gate>,
    pub sender: Sender<Packets>,
    pub sdk_proxy: UnderlyingHw,
    pub receiver: Receiver<Packet>,
}
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Direction {
    Forwards,
    Backwards
}
#[derive(Debug)]
pub enum UnderlyingHw {
    DirectProxy(Proxy),
    OtherHub(&'static LynxHub)
}
impl Direction {
    fn mult(&self) -> f32 {
        match self {
            Forwards => {1.0}
            Backwards => {-1.0}
        }
    }
}

impl LynxHub {
    pub fn new(module: Module, out: Sender<Packets>, sdk_proxy: UnderlyingHw, receiver: Receiver<Packet>, is_over_rs: bool) -> LynxHub {
        LynxHub {
            module,
            last_motor_powers: [AtomicI32::new(0), AtomicI32::new(0), AtomicI32::new(0), AtomicI32::new(0)],
            motor_directions: [AtomicBool::new(true), AtomicBool::new(true), AtomicBool::new(true), AtomicBool::new(true)],
            sender: out,
            sdk_proxy,
            receiver,
            motor_zero_power_behaviors: [AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0)],
            motor_modes: [AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0), AtomicU8::new(0)],
            is_over_rs: if is_over_rs { Some(Rs485Gate::new()) } else { None },
        }
    }
    pub fn get_motor_direction(&self, motor: usize) -> Direction {
        if self.motor_directions[motor].load(Ordering::SeqCst) {
            Forwards
        } else {Backwards}
    }
    pub fn should_consume(&self, data: &Packet) -> Option<Data> {
        if data.src_module_addr == self.module.module_addr {
            match &data.payload_data {
                LynxCommand(it) => {
                    match it.command {
                        LynxGetBulkDataResponse(mut it) => {
                            for i in 0..self.motor_directions.len() {
                                if self.get_motor_direction(i) == Backwards {
                                    it.motors[i].position *= -1;
                                    it.motors[i].velocity *= -1;
                                }
                            }
                            Some(it)
                        }
                        _ => None
                    }
                }
                _ => { None }
            }
        } else { None }
    }
    pub(crate) fn rs485_acquire(&self, pck: &Packet) -> Option<u64> {
        self.is_over_rs
            .as_ref()
            .map(|gate| gate.acquire(pck, None, RS485_LOCKOUT_TIMEOUT))
    }
    pub(crate) fn rs485_arm(&self, generation: Option<u64>, msg_num: u8, pck: &Packet) {
        if let (Some(gate), Some(g)) = (&self.is_over_rs, generation) {
            gate.arm(g, msg_num, pck);
        }
    }
    pub(crate) fn rs485_cancel(&self, generation: Option<u64>) {
        if let (Some(gate), Some(g)) = (&self.is_over_rs, generation) {
            gate.cancel(g);
        }
    }
    #[allow(dead_code)]
    pub(crate) fn rs485_cancel_msg(&self, msg_num: u8) {
        if let Some(gate) = &self.is_over_rs {
            gate.cancel_msg(msg_num);
        }
    }
    pub fn notify_receive_packet(&'static self, pack: &Packet) {
        if let Some(gate) = &self.is_over_rs {
            gate.notify_receive(pack);
        }
    }
    fn prepare_send_packet(&'static self, mut packet: Packet) -> (Packet, u8) {
        let proxy = self.get_proxy();
        let num = register_packet(&proxy.message_list);
        // BIOBUZZ FIX: evict any stale SDK IdTransform on this hub sharing the newly
        // allocated wire message_number so an orphaned SDK request can never steal
        // the response to this Blaze packet.
        proxy.clear_wire_ref(self.module.module_addr, num);
        packet.message_number = num;
        packet.reference_number = num;
        packet.checksum = packet.checksum();
        (packet, num)
    }
    pub fn send_prepared_packet(&'static self, packet: Packet) {
        log::trace!("waiting for packet: d:{} --- {}", packet.dest_module_addr, packet);
        let rs_gen = self
            .is_over_rs
            .as_ref()
            .map(|gate| gate.acquire(&packet, Some(packet.message_number), RS485_LOCKOUT_TIMEOUT));
        log::trace!("done waiting for packet: {:?}", packet.dest_module_addr);
        if let Err(e) = self.sender.send(packet.into()) {
            self.rs485_cancel(rs_gen);
            log::error!("hub write thread gone, dropping packet: {:?}", e);
        }
    }
    pub fn send_packet(&'static self, packet: Packet) -> u8 {
        if self.is_over_rs.is_some() {
            let rs_gen = self.rs485_acquire(&packet);
            let (packet, num) = self.prepare_send_packet(packet);
            self.rs485_arm(rs_gen, num, &packet);
            if let Err(e) = self.sender.send(packet.into()) {
                self.rs485_cancel(rs_gen);
                log::error!("hub write thread gone, dropping packet: {:?}", e);
            }
            num
        } else {
            let (packet, num) = self.prepare_send_packet(packet);
            if let Err(e) = self.sender.send(packet.into()) {
                log::error!("hub write thread gone, dropping packet: {:?}", e);
            }
            num
        }
    }

    fn prepare_send_packets(&'static self, packets: &mut Packets) {
        let proxy = self.get_proxy();
        let num = register_packets(&proxy.message_list, packets.len() as u8);
        for i in 0..packets.len() {
            proxy.clear_wire_ref(self.module.module_addr, num[i]);
            packets[i].message_number = num[i];
            packets[i].reference_number = num[i];
            packets[i].checksum = packets[i].checksum();
        }
    }
    pub fn send_packets(&'static self, mut packets: Packets) -> Option<()> {
        if self.is_over_rs.is_some() {
            return None
        }
        self.prepare_send_packets(&mut packets);
        if let Err(e) = self.sender.send(packets) { log::error!("hub write thread gone, dropping packets: {:?}", e); }
        Some(())
    }
    pub fn get_proxy(&'static self) -> &'static Proxy {
        match &self.sdk_proxy {
            UnderlyingHw::DirectProxy(it) => it,
            UnderlyingHw::OtherHub(it) => it.get_proxy()
        }
    }
    ///construct and then send a lynx command packet. return the message number the response will have
    pub fn send_lynx_packet(&'static self, lynx_command: crate::serialization::lynx_commands::base_lynx_command::LynxCommand) -> u8 {
        let resp = LynxCommand(LynxCommandData { module: &self.module, command: lynx_command });
        let packet = Packet::new_full(resp, self.module.module_addr, 0, 0, 0);
        log::trace!("lynx writing packet {}", packet);
        self.send_packet(packet)
    }
    ///then call hub.send_prepared_packet(packet);
    pub fn prepare_send_lynx_packet(&'static self, lynx_command: crate::serialization::lynx_commands::base_lynx_command::LynxCommand) -> (Packet, u8) {
        let resp = LynxCommand(LynxCommandData { module: &self.module, command: lynx_command });
        let packet = Packet::new_full(resp, self.module.module_addr, 0, 0, 0);
        log::trace!("lynx writing packet {}", packet);
        self.prepare_send_packet(packet)
    }
    pub fn send_lynx_packets(&'static self, lynx_command: Vec<crate::serialization::lynx_commands::base_lynx_command::LynxCommand>) -> Option<()> {
        let packets: Vec<Packet> = lynx_command.into_iter().map(|it| {
            let resp = LynxCommand(LynxCommandData { module: &self.module, command: it });
            Packet::new_full(resp, self.module.module_addr, 0, 0, 0)
        }).collect();
        log::trace!("lynx writing packets {}", packets.len());
        self.send_packets(packets)
    }
    pub fn send_motor_command(&'static self, motor: u8, mut power: f32) {
        power = self.get_motor_direction(motor as usize).mult() * power;
        if power.abs() > 1.0 {
            log::trace!("attempted to fire motor w/ power > 1");
            power = if power > 1.0 {1.0} else {-1.0};
        }
        let calculated = (power * (i16::MAX as f32)) as i16;
        self.send_motor_command_i16(motor, calculated);
    }
    pub fn send_motor_command_i16(&'static self, motor: u8, power: i16) {
        let old_power = self.last_motor_powers[motor as usize].load(Ordering::SeqCst);
        if DO_MOTOR_CACHING.load(Ordering::SeqCst) {
            if old_power.abs_diff(power as i32) <= MOTOR_CACHING_THRESHOLD.load(Ordering::SeqCst) {
                if !(power == 0 && old_power != 0) {
                    return; //don't need to send this it's literally the same value!
                }
            }
        }
        self.last_motor_powers[motor as usize].store(power as i32, Ordering::SeqCst);
        let lynx_command = LynxSetMotorPowerCommand(LynxSetMotorPowerCommandData { motor, power});
        self.send_lynx_packet(lynx_command);
        //let packet = Packet::new(lynx_command.to_command(&self.module), self.module.module_addr, 0);
        //self.send_packet(packet);
    }
    pub fn send_motor_commands(&'static self, mut power: [f64; 4]) -> Option<()> {
        let mut out_power = [None; 4];
        for i in 0..4 {
            if power[i].is_finite() {
                power[i] = self.get_motor_direction(i).mult() as f64 * power[i].clamp(-1.0, 1.0);
                out_power[i] = Some((power[i] * (i16::MAX as f64)) as i16);
            }
        }
        self.send_motor_commands_i16(&out_power)
    }
    pub fn send_motor_commands_i16(&'static self, power: &[Option<i16>]) -> Option<()> {
        let packets: Vec<crate::serialization::lynx_commands::base_lynx_command::LynxCommand> = power.into_iter().enumerate().filter_map(|(i, power)| {
            let power = if let Some(it) = power {*it} else {
                return None;
            };
            let last_power = self.last_motor_powers[i].load(Ordering::SeqCst);
            if last_power.abs_diff(power as i32) <= MOTOR_CACHING_THRESHOLD.load(Ordering::SeqCst) {
                //always actually pass on 0 values to shut motors off. this is very important.
                if !(power == 0 && last_power != 0) && DO_MOTOR_CACHING.load(Ordering::SeqCst) {
                    return None; //don't need to send this it's the same value!
                }
            }
            self.last_motor_powers[i].store(power as i32, Ordering::SeqCst);
            Some(LynxSetMotorPowerCommand(LynxSetMotorPowerCommandData { motor: i as u8, power }))
        }).collect();
        if packets.len() == 0 {
            return Some(())
        }
        self.send_lynx_packets(packets)
    }
    ///here be dragons! This is an entirely untested method, so... idk just don't expect this to work at all.
    pub fn send_servo_command(&'static self, servo: u8, position: f32) {
        let pwm = position * 1800.0 + 600.0;//these taken from the default pwm values. I think
        let pwm = 65535_f32.min(pwm).max(1_f32) as u16;
        let lynx_command = LynxSetServoPulseWidthCommand(LynxSetServoPulseWidthCommandData { servo, pulse_width: pwm});
        self.send_lynx_packet(lynx_command);
    }
    pub fn send_bulk_read(&'static self) {
        let _ = self.send_bulk_read_tracked();
    }
    /// Send a bulk read command and return the wire `message_number` its response will echo in `reference_number`.
    pub fn send_bulk_read_tracked(&'static self) -> u8 {
        let lynx_command = LynxGetBulkDataCommand(LynxGetBulkDataCommandData {});
        self.send_lynx_packet(lynx_command)
    }
    pub fn set_direction(&self, motor: u8, direction: Direction) {
        self.motor_directions[motor as usize].store(direction == Forwards, Ordering::SeqCst);
    }

    pub fn set_zero_power_behavior(&'static self, motor: u8, zpb: DcMotorZeroPowerBehavior) {
        self.set_behavior(motor, self.get_motor_mode(motor), zpb);
    }
    pub fn set_motor_mode(&'static self, motor: u8, mode: DcMotorRunMode) {
        self.set_behavior(motor, mode, self.get_zero_power_behavior(motor));
    }
    pub fn set_behavior(&'static self, motor: u8, run_mode: DcMotorRunMode, zero_power_behavior: DcMotorZeroPowerBehavior) {
        let lynx_command = LynxSetMotorChannelModeCommand(LynxSetMotorChannelModeCommandData {
            motor,
            run_mode,
            zero_power_behavior,
        });
        self.send_lynx_packet(lynx_command);

        self.set_motor_mode_inner_(motor, run_mode);
        self.set_zero_power_behavior_inner_(motor, zero_power_behavior);
    }
    ///Returns whether the packet was actually sent
    pub(crate) fn send_from_sdk(&'static self, packet: Packet, from_another_proxy: Option<&'static LynxHub>) -> bool {
        //this function sends on data we just got from the sdk. it's here because the ex hub may not
        //have the same underlying serial port as the ctrl hub, so we determine which one to look at
        //and call it.
        match &self.sdk_proxy {
            UnderlyingHw::DirectProxy(sdk_proxy) => {
                sdk_proxy.write(packet, from_another_proxy)
            }
            UnderlyingHw::OtherHub(it) => {
                if !it.send_from_sdk(packet, if self.is_over_rs.is_some() {Some(self)} else {None}) {
                    //self.notify_receive_packet(); //TODO
                }
                true
            }
        }
    }
    pub(crate) fn read_for_sdk(&self, len: i32) -> Vec<u8> {
        match &self.sdk_proxy {
            UnderlyingHw::DirectProxy(it) => {it.read(len as usize)}
            UnderlyingHw::OtherHub(it) => {it.read_for_sdk(len)}
        }
    }
    pub fn get_for_id(id: u8) -> &'static LynxHub {
        Self::get_for_id_careful(id).expect("get_for_id_careful found no hub 0!")
    }
    pub fn ctrl_hub_inited() -> bool {
        HUB_0.get().is_some()
    }
    pub fn get_for_id_careful(id: u8) -> Option<&'static LynxHub> {
        if let Some(hub) = HUB_1.get() {
            if hub.module.module_addr == id {
                Some(hub)
            } else {
                Some(HUB_0.get().expect("no hub 0!"))
            }
        } else {
            HUB_0.get()
        }
    }

    pub fn get_zero_power_behavior(&self, motor: u8) -> DcMotorZeroPowerBehavior {
        let num = self.motor_zero_power_behaviors[motor as usize].load(Ordering::SeqCst);
        DcMotorZeroPowerBehavior::try_from(num).expect("invalid zero power behavior")
    }
    pub fn get_motor_mode(&self, motor: u8) -> DcMotorRunMode {
        let num = self.motor_modes[motor as usize].load(Ordering::SeqCst);
        DcMotorRunMode::try_from(num).expect("invalid motor run mode")
    }
    pub fn set_zero_power_behavior_inner_(&self, motor: u8, zpb: DcMotorZeroPowerBehavior) {
        self.motor_zero_power_behaviors[motor as usize].store(zpb as u8, Ordering::SeqCst);
    }
    pub fn set_motor_mode_inner_(&self, motor: u8, mm: DcMotorRunMode) {
        self.motor_modes[motor as usize].store(mm as u8, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod rs485_gate_tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use crate::serialization::commands::AckData;

    fn ack_packet(src: u8, ref_num: u8) -> Packet {
        Packet::new_full(
            Command::Ack(AckData { attention_required: false }),
            0,
            src,
            ref_num,
            1,
        )
    }

    #[test]
    fn late_or_unsolicited_reply_does_not_release_gate() {
        let gate = Arc::new(Rs485Gate::new());
        let p1 = Packet::null();
        let gen1 = gate.acquire(&p1, None, Duration::from_millis(50));
        gate.arm(gen1, 10, &p1);

        // Wrong reference number (late reply to msg 9) must NOT release the gate.
        assert!(!gate.notify_receive(&ack_packet(2, 9)));
        {
            let st = gate.state.lock().unwrap();
            assert!(st.busy);
            assert_eq!(st.outstanding_msg, Some(10));
        }

        // Matching reference number releases the gate immediately.
        assert!(gate.notify_receive(&ack_packet(2, 10)));
        {
            let st = gate.state.lock().unwrap();
            assert!(!st.busy);
            assert_eq!(st.outstanding_msg, None);
        }
    }

    #[test]
    fn cancel_and_cancel_msg_respect_generation_and_msg() {
        let gate = Rs485Gate::new();
        let p = Packet::null();

        let g1 = gate.acquire(&p, None, Duration::from_millis(50));
        gate.arm(g1, 20, &p);
        assert!(!gate.notify_receive(&ack_packet(2, 19)));
        gate.cancel_msg(19);
        assert!(gate.state.lock().unwrap().busy);
        gate.cancel_msg(20);
        assert!(!gate.state.lock().unwrap().busy);

        let g2 = gate.acquire(&p, Some(21), Duration::from_millis(50));
        // Stale generation cancel must not release g2.
        gate.cancel(g1);
        assert!(gate.state.lock().unwrap().busy);
        gate.cancel(g2);
        assert!(!gate.state.lock().unwrap().busy);
    }

    #[test]
    fn timeout_takeover_serializes_concurrent_waiters() {
        let gate = Arc::new(Rs485Gate::new());
        let t0 = Instant::now();
        let timeout = Duration::from_millis(30);

        // Sender 1 acquires & arms msg 10, whose reply is lost.
        let g1 = gate.acquire(&Packet::null(), Some(10), timeout);
        assert!(g1 > 0);

        // Spawn two concurrent waiters; whichever wins after the 30 ms timeout holds
        // the bus for 20 ms before its reply arrives. Their active windows MUST NOT overlap.
        let spawn_waiter = |gate: Arc<Rs485Gate>, msg: u8| {
            thread::spawn(move || {
                let _g = gate.acquire(&Packet::null(), Some(msg), timeout);
                let acquired = Instant::now();
                thread::sleep(Duration::from_millis(20));
                let released = Instant::now();
                assert!(gate.notify_receive(&ack_packet(2, msg)));
                (acquired, released)
            })
        };

        let t2 = spawn_waiter(gate.clone(), 11);
        let t3 = spawn_waiter(gate.clone(), 12);

        let (a2, r2) = t2.join().unwrap();
        let (a3, r3) = t3.join().unwrap();

        let (first_acq, first_rel, second_acq) = if a2 <= a3 {
            (a2, r2, a3)
        } else {
            (a3, r3, a2)
        };
        assert!(
            first_acq.duration_since(t0) >= Duration::from_millis(25),
            "first waiter timed out too early: {:?}",
            first_acq.duration_since(t0)
        );
        assert!(
            second_acq >= first_rel,
            "second waiter barged in before first finished: first_rel={:?}, second_acq={:?}",
            first_rel.duration_since(t0),
            second_acq.duration_since(t0)
        );
    }
}