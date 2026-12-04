use crate::control::robot::{BulkReadHandler, Robot};
use crate::serialization::i2c_comms::i2c_device::I2CDeviceHandler;
use crate::serialization::i2c_comms::pinpoint_i2c::{PinpointI2C, PinpointRegister, PinpointSnapshot};
use crate::{catch, get_servo_hubs_init_data, BLAZEFTC_CLASS, JAVA_VM, HUB_1};
use crossbeam_channel::{select, unbounded, Receiver, Sender, TryRecvError};
use jni::errors::Error;
use jni::objects::{JByteArray, JClass, JObject, JString};
use jni::{jni_sig, jni_str, Env, JValue};
use std::{str, thread};
use std::fmt::Debug;
use std::pin::pin;
use std::time::Duration;
use jni::sys::{jbyte, jsize};
use crate::control::hardware::LynxHub;
use crate::serialization::command_data::CommandData;
use crate::serialization::i2c_comms::octoquad_i2c::{OctoQuadI2C, OctoQuadRegisters, OctoQuadSnapshot, ReadMode};
use crate::serialization::lynx_commands::base_lynx_command::LynxCommand::LynxGetBulkDataCommand;
use crate::serialization::lynx_commands::lynx_commands::{LynxGetBulkDataCommandData, LynxGetBulkDataResponseData};
use crate::telemetry::telemetry::{get_allowed_to_send_dangerous_packets, get_class_loader, load_class};
use crate::threads::repeating_scheduler::Order;

// ---------------------------------------------------------------------------------------------
// Pinpoint setPose (BIOBUZZ addition)
//
// Java queues a target pose (inches, inches, radians) with `BlazePose.setPinpointPose`. On the next
// Pinpoint sample the handler below computes a rigid offset that maps that raw sample onto the
// target, then applies the offset to every later sample (pose and field-frame velocity) before they
// reach Java. Nothing is written to the Pinpoint over I2C, so this never blocks, never collides with
// an in-flight bulk read, and takes effect on the very next sample.
//
// Every sample sent to Java carries the epoch of the last applied request as 4 extra LE bytes after
// the 40-byte snapshot. The stock Kotlin parser reads fixed offsets and ignores them. Our Java
// localizer uses them to drop samples taken before its latest setPose, so the pose never jumps back.
// ---------------------------------------------------------------------------------------------
#[derive(Debug, Clone, Copy)]
pub(crate) struct PinpointPoseRequest { pub x_in: f32, pub y_in: f32, pub h_rad: f32, pub epoch: u32 }
static PINPOINT_POSE_REQUEST: std::sync::Mutex<Option<PinpointPoseRequest>> = std::sync::Mutex::new(None);
pub(crate) fn request_pinpoint_pose(req: PinpointPoseRequest) {
    log::info!("pinpoint setPose requested: {:?}", req);
    *PINPOINT_POSE_REQUEST.lock().unwrap_or_else(|e| e.into_inner()) = Some(req);
}
pub(crate) fn clear_pinpoint_pose_request() {
    PINPOINT_POSE_REQUEST.lock().unwrap_or_else(|e| e.into_inner()).take();
}
fn take_pinpoint_pose_request() -> Option<PinpointPoseRequest> {
    PINPOINT_POSE_REQUEST.lock().unwrap_or_else(|e| e.into_inner()).take()
}
fn wrap_angle(a: f32) -> f32 {
    let tau = std::f32::consts::TAU;
    let mut a = a % tau;
    if a > std::f32::consts::PI { a -= tau } else if a <= -std::f32::consts::PI { a += tau }
    a
}
/// out = R(dh) * raw + (dx, dy); heading + dh. Velocities are field-frame, so they rotate too.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct PoseOffset { dx: f32, dy: f32, dh: f32 }
impl PoseOffset {
    fn solve(raw: &PinpointSnapshot, req: &PinpointPoseRequest) -> PoseOffset {
        let dh = wrap_angle(req.h_rad - raw.heading);
        let (s, c) = dh.sin_cos();
        PoseOffset {
            dx: req.x_in - (c * raw.x_position - s * raw.y_position),
            dy: req.y_in - (s * raw.x_position + c * raw.y_position),
            dh,
        }
    }
    fn apply(&self, raw: &PinpointSnapshot) -> PinpointSnapshot {
        if *self == PoseOffset::default() { return *raw; }
        let (s, c) = self.dh.sin_cos();
        let mut out = *raw;
        out.x_position = c * raw.x_position - s * raw.y_position + self.dx;
        out.y_position = s * raw.x_position + c * raw.y_position + self.dy;
        out.heading = wrap_angle(raw.heading + self.dh);
        out.x_velocity = c * raw.x_velocity - s * raw.y_velocity;
        out.y_velocity = s * raw.x_velocity + c * raw.y_velocity;
        out
    }
}
#[derive(Debug, Clone, Copy)]
pub(crate) struct PinpointSample { snapshot: PinpointSnapshot, epoch: u32 }
impl Into<Vec<u8>> for PinpointSample {
    fn into(self) -> Vec<u8> {
        let mut v = self.snapshot.to_bytes();
        v.extend_from_slice(&self.epoch.to_le_bytes());
        v
    }
}

pub struct JNICrossPinpointHandler {
    snapshot_tx: Sender<PinpointSample>,
    resend_rx: Receiver<bool>,
    sending: bool,
    datas: usize,
    scheduled: bool,
    offset: PoseOffset,
    epoch: u32,
}
impl I2CDeviceHandler<PinpointI2C, PinpointSnapshot, PinpointRegister> for JNICrossPinpointHandler {
    fn handle(&mut self, _: &Robot, device: &mut Box<PinpointI2C>, data: &PinpointSnapshot) {
        if self.datas < 5 {
            log::info!("got a pinpoint data! {}", self.datas)
        }
        handle_keep_sending(&self.resend_rx, &mut self.sending);
        if self.sending && !self.scheduled {
            device.fire_bulk_read_request();
        }
        if let Some(req) = take_pinpoint_pose_request() {
            self.offset = PoseOffset::solve(data, &req);
            self.epoch = req.epoch;
            log::info!("pinpoint setPose applied: raw ({:.2}, {:.2}, {:.3}) -> target ({:.2}, {:.2}, {:.3}), offset {:?}, epoch {}",
                data.x_position, data.y_position, data.heading, req.x_in, req.y_in, req.h_rad, self.offset, self.epoch);
        }
        let sample = PinpointSample { snapshot: self.offset.apply(data), epoch: self.epoch };
        if let Err(it) =  self.snapshot_tx.send(sample) {
            log::info!("snapshot tx null!!! ignoring... {}", it);
            self.sending = false;
        }
        self.datas += 1;
    }
    //o=outer, i=inner
}
impl JNICrossPinpointHandler {
    pub fn put_on_robot(robot: &mut Robot, orders: &mut Vec<Order>) -> Option<()> {
        log::info!("running jni put on robot: {:?}, {:?}, {:?}, {:?}",
            robot.get_property("internalPinpointHub"),
            robot.get_property("internalPinpointBus"),
            robot.get_property("internalPinpointCallbackName"),
            robot.get_property("internalPinpointUpdateFreq")
        );
        let hub = if robot.get_property("internalPinpointHub")?.eq_ignore_ascii_case("hub0") {
            robot.hub_0
        } else { robot.hub_1? };

        log::info!("abt to get pinpoint bus id");
        let mut pinpoint = if let Ok(bus_id) = robot.get_property("internalPinpointBus")?.parse::<u8>() {
            //0 <= bus_id <= 4, I think
            //i2c addr is hardcoded
            PinpointI2C::new(hub, bus_id, 49)
        } else {return None;};

        let (order_m_tx, order_m_rx) = unbounded();
        let sch = if let Some(freq) = robot.get_property("internalPinpointUpdateFreq")
                && hub.is_over_rs.is_none() {
            let micros: u64 = freq.parse().unwrap_or(10_000);//10 ms default
            let cmd = pinpoint.get_read_lynx_command();
            let func = pinpoint.fire_bulk_read_req_func();
            let order = Order::new(Duration::ZERO, Duration::from_micros(micros), func)
                .set_pause_receiver(order_m_rx);
            pinpoint.mistake_alert_sender = Some(order_m_tx);
            orders.push(order);
            true
        } else {
            log::info!("firing pinpoint!");
            pinpoint.fire_bulk_read_request();
            false
        };

        let cb_name = robot.get_property("internalPinpointCallbackName")?;
        let handler = Self::new(cb_name, robot, sch);
        robot.add_i2c_device(Box::new(pinpoint), vec![Box::new(handler)]);
        Some(())
    }
    fn new(name: String, robot: &mut Robot, scheduled: bool) -> JNICrossPinpointHandler {
        log::info!("creating new jni cross handler!");
        let (snapshot_tx, snapshot_rx) = unbounded();
        let (resend_tx, resend_rx) = unbounded();
        let (kill_tx, kill_rx) = unbounded();
        robot.add_kill_signal_sender(kill_tx);
        spawn_java_thread(name, resend_tx, snapshot_rx, kill_rx);
        JNICrossPinpointHandler { snapshot_tx, resend_rx, sending: true, datas: 0, scheduled, offset: PoseOffset::default(), epoch: 0 }
    }
}


pub struct JNICrossOctoQuadHandler {
    snapshot_tx: Sender<OctoQuadSnapshot>,
    resend_rx: Receiver<bool>,
    sending: bool,
    datas: usize,
    scheduled: bool,
}
impl I2CDeviceHandler<OctoQuadI2C, OctoQuadSnapshot, OctoQuadRegisters> for JNICrossOctoQuadHandler {
    fn handle(&mut self, _: &Robot, device: &mut Box<OctoQuadI2C>, data: &OctoQuadSnapshot) {
        if self.datas < 5 {
            log::info!("got a pinpoint data! {}", self.datas)
        }
        handle_keep_sending(&self.resend_rx, &mut self.sending);
        if self.sending && !self.scheduled {
            device.fire_bulk_read_request();
        }
        if let Err(it) =  self.snapshot_tx.send((*data).clone()) {
            log::info!("snapshot tx null!!! ignoring... {}", it);
            self.sending = false;
        }
        self.datas += 1;
    }
    //o=outer, i=inner
}
impl JNICrossOctoQuadHandler {
    pub fn put_on_robot(robot: &mut Robot, orders: &mut Vec<Order>) -> Option<()> {
        log::info!("running jni put on robot: {:?}, {:?}, {:?}, {:?}, {:?}",
            robot.get_property("internalOctoquadHub"),
            robot.get_property("internalOctoquadBus"),
            robot.get_property("internalOctoquadCallbackName"),
            robot.get_property("internalOctoquadUpdateFreq"),
            robot.get_property("internalOctoquadReadMode")
        );
        let hub = if robot.get_property("internalOctoquadHub")?.eq_ignore_ascii_case("hub0") {
            robot.hub_0
        } else { robot.hub_1? };

        log::info!("abt to get pinpoint bus id");
        let mut octoquad = if let Ok(bus_id) = robot.get_property("internalOctoquadBus")?.parse::<u8>() {
            //0 <= bus_id <= 4, I think
            //i2c addr is hardcoded
            OctoQuadI2C::new(hub, bus_id, 0x30, ReadMode(robot.get_property("internalOctoquadReadMode")?.parse::<u8>().ok()?))
        } else {return None;};

        let (order_m_tx, order_m_rx) = unbounded();
        let sch = if let Some(freq) = robot.get_property("internalOctoquadUpdateFreq")
            && hub.is_over_rs.is_none() {
            let micros: u64 = freq.parse().unwrap_or(10_000);//10 ms default
            let func = octoquad.fire_bulk_read_req_func();
            let order = Order::new(Duration::ZERO, Duration::from_micros(micros), func)
                .set_pause_receiver(order_m_rx);
            octoquad.mistake_alert_sender = Some(order_m_tx);
            orders.push(order);
            true
        } else {
            log::info!("firing pinpoint!");
            octoquad.fire_bulk_read_request();
            false
        };

        let cb_name = robot.get_property("internalOctoquadCallbackName")?;
        let handler = Self::new(cb_name, robot, sch);
        robot.add_i2c_device(Box::new(octoquad), vec![Box::new(handler)]);
        Some(())
    }
    fn new(name: String, robot: &mut Robot, scheduled: bool) -> Self {
        log::info!("creating new jni cross handler!");
        let (snapshot_tx, snapshot_rx) = unbounded();
        let (resend_tx, resend_rx) = unbounded();
        let (kill_tx, kill_rx) = unbounded();
        robot.add_kill_signal_sender(kill_tx);
        spawn_java_thread(name, resend_tx, snapshot_rx, kill_rx);
        Self { snapshot_tx, resend_rx, sending: true, datas: 0, scheduled }
    }
}

pub struct JNICrossBulkReadHandler {
    bulk_data_tx: Sender<LynxGetBulkDataResponseData>,
    resend_rx: Receiver<bool>,
    sending: bool,
    datas: usize,
    hub: &'static LynxHub,
    scheduled: bool,
}
impl BulkReadHandler for JNICrossBulkReadHandler {
    fn update(&mut self, robot: &Robot, data: &LynxGetBulkDataResponseData) {
        if self.datas < 5 {
            log::info!("got a br data! {}", self.datas)
        }
        handle_keep_sending(&self.resend_rx, &mut self.sending);
        if self.sending && !self.scheduled {
            self.hub.send_bulk_read();
        }
        if let Err(it) =  self.bulk_data_tx.send((*data).clone()) {
            log::info!("snapshot tx null!!! ignoring... {}", it);
            //self.sending = false;
        }
        self.datas += 1;
    }
}
impl JNICrossBulkReadHandler {
    pub fn put_on_robot(robot: &mut Robot, is_ctrl: bool, orders: &mut Vec<Order>) -> Option<()> {
        let ctrl = if is_ctrl { "chub" } else { "exhub" };
        let num = robot.get_property(&format!("attachBulkRead{}", ctrl))?
            .parse().unwrap_or(1);
        let callback_name = robot.get_property(&format!("bulkReadCallbackName{}", ctrl))?;
        log::info!("running jni put on robot: {:?}, {:?}",
            num,
            callback_name
        );
        let hub = if is_ctrl {
            robot.hub_0
        } else { robot.hub_1? };

        log::info!("get prop {}: {:?}", format!("bulkReadUpdateFreq{}", ctrl), robot.get_property(&format!("bulkReadUpdateFreq{}", ctrl)));
        let allowed = is_ctrl || (HUB_1.get().map(|it| it.is_over_rs.is_none()) == Some(true));
        let sched = if let Some(freq) = robot.get_property(&format!("bulkReadUpdateFreq{}", ctrl)) && allowed {
            let micros: u64 = freq.parse().unwrap_or(5_000);//5 ms default
            log::info!("setting up scheduled bulk reads ch:{}, {} micros", is_ctrl, micros);
            let order = Order::new(Duration::ZERO, Duration::from_micros(micros), Box::new(|| {
                hub.send_bulk_read();
            }));
            orders.push(order);
            true
        } else {
            log::info!("firing bulk reads!");
            for _ in 0..num {
                hub.send_bulk_read();
                thread::sleep(Duration::from_millis(1)); //start them staggered
            }
            false
        };

        let handler = Self::new(callback_name, robot, hub, sched);
        if is_ctrl {robot.add_hub_0_handler(handler)} else {robot.add_hub_1_handler(handler)};
        Some(())
    }
    fn new(name: String, robot: &mut Robot, hub: &'static LynxHub, scheduled: bool) -> Self {
        log::info!("creating new jni cross handler! (br)");
        let (bulk_data_tx, bulk_data_rx) = unbounded();
        let (resend_tx, resend_rx) = unbounded();
        let (kill_tx, kill_rx) = unbounded();
        robot.add_kill_signal_sender(kill_tx);
        spawn_java_thread(name, resend_tx, bulk_data_rx, kill_rx);
        Self { bulk_data_tx, resend_rx, sending: true, datas: 0, hub, scheduled }
    }
}
fn handle_keep_sending(resend_rx: &Receiver<bool>, sending: &mut bool) {
    match resend_rx.try_recv() {
        Ok(it) => {
            if *sending && !it {
                *sending = false;
                log::info!("java middleware ordered to stop")
            }
            //if !get_allowed_to_send_dangerous_packets() {
            //    self.sending = false;
            //}
        }
        Err(it) => {
            if it.is_disconnected() {
                //if not disconnected it errored because there's nothing in the channel
                //on the other hand. if the channel was dc normally, it should have had a normal
                //false in it which would get processed first so we can ignore this error
                log::info!("resend_rx null! err: {} ignore", it);
                //self.sending = false;
            }
        }
    }
}
fn spawn_java_thread<T>(name: String, resend_tx: Sender<bool>, data_rx: Receiver<T>, kill_rx: Receiver<()>) where T: Into<Vec<u8>> + Send + Debug + 'static {
    let _ = thread::spawn(move || {
        catch(move || {
            log::info!("spawning java talk thread... br");
            let vm = JAVA_VM.get().unwrap();
            log::info!("java br thread result: {:?}", vm.attach_current_thread(move |env: &mut Env| -> Result<(), Error> {
                    java_thread(env, name, resend_tx, data_rx, kill_rx);
                    log::info!("java br thread shutting down...");
                    Ok(())
                }));
            log::info!("JAVA THREAD EXITED br");
        }, "java closure thread");
    });
}
fn java_thread<T>(env: &mut Env, name: String, resend_tx: Sender<bool>, data_rx: Receiver<T>, kill_rx: Receiver<()>) where T: Into<Vec<u8>> + Send + Debug + 'static {
    log::info!("running java thread!!!");
    let resend_tx = resend_tx;//force keep it? idk.
    let object: &JObject = BLAZEFTC_CLASS.get().unwrap().as_obj();
    let class_loader = get_class_loader(env, object);
    let blazeftc_class = load_class(env, &class_loader, "dev.anygeneric.blazeftc.BlazeFTC");

    let jstr: JString = env
        .new_string(name)
        .expect("could not create java string - pinpoint jni");

    let arr = env.byte_array_from_slice(&vec![0b0; 44]) // 40-byte snapshot + 4-byte pose epoch
        .expect("could not create java bytes - pinpoint jni");
    let mut running = true;
    while running {
        select! {
                recv(kill_rx) -> msg => {
                    let _ = resend_tx.send(false);
                    log::info!("java thread got kill signal!");
                    running = false;
                }
                recv(data_rx) -> mut msg => {
                    while !data_rx.is_empty() {
                        msg = data_rx.recv();
                    }
                    // BIOBUZZ FIX: on stop the robot thread drops the data sender; crossbeam may pick this
                    // arm instead of kill_rx. That used to panic (RecvError) on many stops.
                    let msg: T = match msg {
                        Ok(it) => it,
                        Err(_) => {
                            log::info!("java thread data channel closed; exiting");
                            running = false;
                            continue;
                        }
                    };
                    let in_bytes = msg.into();
                    let in_bytes: Vec<jbyte> = in_bytes.into_iter().map(|it| it as jbyte).collect();
                    arr.set_region(env, 0, in_bytes.as_slice())
                        .expect("could not set region in pinpoint 0");

                    let output = env.call_static_method(&blazeftc_class, jni_str!("sendBytes"),
                            jni_sig!("(Ljava/lang/String;[B)[B"),
                            &[JValue::Object(&jstr), JValue::Object(&arr)])
                        .expect("call to sendBytes fail - pinpoint jni")
                        .l().expect("could not get obj from sendBytes - pinpoint jni");
                    let output = JByteArray::cast_local(env, output)
                        .expect("could not get bytes - pinpoint jni");
                    let byte_len = output.len(env).expect("could not get byte len");
                    let mut bytes = vec![0b0 as jbyte; byte_len];
                    output.get_region(env, 0, bytes.as_mut_slice()).expect("could not get region");
                    env.delete_local_ref(output);
                    if bytes.len() == 1 && (bytes[0] as u8) == 0 {
                        let _ = resend_tx.send(false);
                        log::info!("got out bytes 0!!!");
                        running = false;
                    }
                    //so... we shut down if we get a kill channel signal *or* java sends us a [0] array.
                }
            }
    }
    log::info!("java thread returning dc: {:?}/{:?}", kill_rx.try_recv(), data_rx.try_recv());
}
