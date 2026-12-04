use std::error::Error;
use std::fmt::{Debug};
use std::ops::Add;
use std::panic::UnwindSafe;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use crossbeam_channel::Sender;
use num_enum::{IntoPrimitive, TryFromPrimitive};
use crate::control::hardware::{Direction, LynxHub};
use crate::serialization::command::Command;
use crate::serialization::i2c_comms::i2c_device::{I2CDevice, I2CDeviceResult, ToLeBytes};
use crate::serialization::lynx_commands::base_lynx_command::LynxCommand;
use crate::serialization::lynx_commands::lynx_commands::{LynxI2CReadStatusQueryCommandData, LynxI2CWriteReadMultipleBytesCommandData};
use crate::serialization::packet::Packet;
use PinpointRegister::*;
use crate::get_prop;
use crate::threads::scheduler::schedule_packet;

pub struct PinpointI2C {
    hub: &'static LynxHub,
    bus: u8,
    i2c_addr: u8,
    packets_in_flight: Arc<Mutex<Vec<u8>>>,
    pub mistake_alert_sender: Option<Sender<Instant>>,
    nacks: Arc<std::sync::atomic::AtomicU32>,
}
impl I2CDevice<PinpointSnapshot, PinpointRegister> for PinpointI2C {
    fn get_location(&self) -> (&'static LynxHub, u8, u8) {
        (self.hub, self.bus, self.i2c_addr)
    }

    fn get_packet_utils(&self) -> (&Arc<Mutex<Vec<u8>>>, &Option<Sender<Instant>>) {
        (&self.packets_in_flight, &self.mistake_alert_sender)
    }

    fn get_read_mode(&self) -> u8 {
        0
    }

    fn expected_len(&self) -> usize { 40 }

    fn restart_transaction(&self) {
        // Scheduled mode re-fires on its own every period; only the response-driven chain needs a kick,
        // otherwise one bad read stops Pinpoint updates for the rest of the OpMode.
        if self.mistake_alert_sender.is_none() {
            self.packets_in_flight.lock().unwrap_or_else(|e| e.into_inner()).clear();
            self.fire_bulk_read_request();
        }
    }

    fn nack_counter(&self) -> Option<&std::sync::atomic::AtomicU32> { Some(&self.nacks) }
}
impl PinpointI2C {
    const IN_TO_MM: f32 = 25.4;
    pub fn new(hub: &'static LynxHub, bus: u8, i2c_addr: u8) -> PinpointI2C {
        PinpointI2C {
            hub,
            bus,
            i2c_addr,
            packets_in_flight: Arc::new(Mutex::new(vec![])),
            mistake_alert_sender: None,
            nacks: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        }
    }
    fn get_2nd_delay() -> Option<u64> {
        match get_prop("pinpoint2ndDelay") {
            None => { Some(1010) }
            Some(it) => {
                match it.parse() {
                    Ok(it) => Some(it),
                    Err(_) => {
                        None //if null/empty, don't use this feature
                    },
                }
            }
        }
    }
    pub(crate) fn get_read_lynx_command(&self) -> LynxCommand {
        LynxCommand::LynxI2CWriteReadMultipleBytesCommand(LynxI2CWriteReadMultipleBytesCommandData {
            i2c_bus: self.bus,
            i2c_addr_7bit: self.i2c_addr,
            bytes_to_read: 40,
            i2c_start_addr: 18,//magic value idk
        })
    }
    pub fn fire_bulk_read_request(&self) {
        log::trace!("firing pinpoint bulk read req");
        let cmd = self.get_read_lynx_command();
        let pif = self.hub.send_lynx_packet(cmd);

        if let Some(sched_time) = Self::get_2nd_delay() {
            self.fire_future_read(sched_time);
        } else {
            self.add_pif(pif);
        }
    }
    pub fn fire_bulk_read_req_func(&self) -> Box<dyn FnMut() + 'static + Send + Sync + UnwindSafe> {
        let pin = PinpointI2C {
            hub: self.hub,
            bus: self.bus,
            i2c_addr: self.i2c_addr,
            packets_in_flight: self.packets_in_flight.clone(),
            mistake_alert_sender: None,
            nacks: self.nacks.clone(),
        };
        Box::new(move || {
            pin.fire_bulk_read_request();
        })
    }
    fn fire_future_read(&self, schedule_time: u64) {
        log::trace!("firing pinpoint future read req");
        let cmd = LynxCommand::LynxI2CReadStatusQueryCommand(LynxI2CReadStatusQueryCommandData {i2c_bus: self.bus});
        let (pack, id) = self.hub.prepare_send_lynx_packet(cmd);
        self.add_pif(id);
        if schedule_time == 0 {//if it's 0 just send it now!
            self.hub.send_prepared_packet(pack);
        } else {
            schedule_packet(Instant::now().add(Duration::from_micros(schedule_time)), pack, self.hub);
        }
    }

    pub fn set_pod_offsets(&self, xoffset: f32, yoffset: f32) -> &Self {
        self.write_register(XPodOffset, xoffset * Self::IN_TO_MM);
        self.write_register(YPodOffset, yoffset * Self::IN_TO_MM)
    }
    const SWINGARM_POD: f32 = 13.26291192f32; //ticks per mm for the goBILDA Swingarm Pods
    const FOUR_BAR_POD: f32 = 19.89436789f32; //ticks per mm for the goBILDA 4-Bar Pods --- this taken from the drivers
    pub fn set_encoder_resolution(&self, er: EncoderResolution) -> &Self {
        let out = match er {
            EncoderResolution::SWINGARM_POD => {Self::SWINGARM_POD}
            EncoderResolution::FOURBAR => {Self::FOUR_BAR_POD}
            EncoderResolution::CUSTOM(it) => {it}
        };
        self.write_register(TicksPerMm, out)
    }
    pub fn recalibrate_imu(&self) {
        self.write_register(PinpointRegister::DeviceControl, DeviceControl::RecalibrateImu);
    }
    pub fn reset_pos_and_imu(&self) {
        self.write_register(PinpointRegister::DeviceControl, DeviceControl::ResetPosAndImu);
    }
    pub fn set_encoder_direction(&self, pod: Pod, direction: Direction) -> &Self {
        let dc = if pod == Pod::X {
            match direction {
                Direction::Forwards => {DeviceControl::SetXEncoderForward}
                Direction::Backwards => {DeviceControl::SetXEncoderReversed}
            }
        } else {
            match direction {
                Direction::Forwards => {DeviceControl::SetYEncoderForward}
                Direction::Backwards => {DeviceControl::SetYEncoderReversed}
            }
        };
        self.write_register(PinpointRegister::DeviceControl, dc)
    }
    pub fn set_yaw_resolution(&self, resolution: f32) -> &Self {
        self.write_register(YawScalar, resolution)
    }
    pub fn set_pos(&self, pod: Pod, pos_in: f32) -> &Self {
        self.write_register(match pod { Pod::X => {XPosition} Pod::Y => {YPosition} }, pos_in * Self::IN_TO_MM)
    }
    pub fn set_heading(&self, heading_rad: f32) -> &Self {
        self.write_register(HOrientation, heading_rad)
    }
}
#[derive(Debug, Copy, Clone)]
#[derive(PartialEq)]
pub struct PinpointSnapshot {
    pub device_status: i32,
    pub loop_time: i32,
    pub x_encoder_position: i32,
    pub y_encoder_position: i32,
    pub x_position: f32,
    pub y_position: f32,
    pub heading: f32,
    pub x_velocity: f32,
    pub y_velocity: f32,
    pub h_velocity: f32
}
impl PinpointSnapshot {
    const MM_TO_IN: f32 = 1f32/25.4f32;
    fn new(data: &[u8]) -> PinpointSnapshot {
        // BIOBUZZ FIX: never panic on a short buffer (missing words read as 0).
        let w = |i: usize| -> [u8; 4] { data.get(i..i + 4).and_then(|s| s.try_into().ok()).unwrap_or([0; 4]) };
        let device_status = i32::from_le_bytes(w(0));
        let loop_time = i32::from_le_bytes(w(4));
        let x_encoder_position = i32::from_le_bytes(w(8));
        let y_encoder_position = i32::from_le_bytes(w(12));
        let x_position = f32::from_le_bytes(w(16)) * Self::MM_TO_IN;
        let y_position = f32::from_le_bytes(w(20)) * Self::MM_TO_IN;
        let heading = f32::from_le_bytes(w(24));
        let x_velocity = f32::from_le_bytes(w(28)) * Self::MM_TO_IN;
        let y_velocity = f32::from_le_bytes(w(32)) * Self::MM_TO_IN;
        let h_velocity = f32::from_le_bytes(w(36));
        PinpointSnapshot {
            device_status,
            loop_time,
            x_encoder_position,
            y_encoder_position,
            x_position,
            y_position,
            heading,
            x_velocity,
            y_velocity,
            h_velocity,
        }
    }
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let mut data = Vec::with_capacity(40);

        data.extend_from_slice(&self.device_status.to_le_bytes());
        data.extend_from_slice(&self.loop_time.to_le_bytes());
        data.extend_from_slice(&self.x_encoder_position.to_le_bytes());
        data.extend_from_slice(&self.y_encoder_position.to_le_bytes());
        data.extend_from_slice(&(self.x_position / Self::MM_TO_IN).to_le_bytes());
        data.extend_from_slice(&(self.y_position / Self::MM_TO_IN).to_le_bytes());
        data.extend_from_slice(&self.heading.to_le_bytes());
        data.extend_from_slice(&(self.x_velocity / Self::MM_TO_IN).to_le_bytes());
        data.extend_from_slice(&(self.y_velocity / Self::MM_TO_IN).to_le_bytes());
        data.extend_from_slice(&self.h_velocity.to_le_bytes());

        data
    }
}
impl Into<Vec<u8>> for PinpointSnapshot {
    fn into(self) -> Vec<u8> {
        self.to_bytes()
    }
}
impl From<(u8, Vec<u8>)> for PinpointSnapshot {
    fn from((_, value): (u8, Vec<u8>)) -> Self {
        Self::new(&value)
    }
}
#[repr(u8)]
#[derive(Debug, Copy, Clone, PartialEq, Eq, TryFromPrimitive, IntoPrimitive)]
pub enum PinpointRegister {
    DeviceId = 1,
    DeviceVersion = 2,
    DeviceStatus = 3,
    DeviceControl = 4,
    LoopTime = 5,
    XEncoderValue = 6,
    YEncoderValue = 7,
    XPosition = 8,
    YPosition = 9,
    HOrientation = 10,
    XVelocity = 11,
    YVelocity = 12,
    HVelocity = 13,
    TicksPerMm = 14,
    XPodOffset = 15,
    YPodOffset = 16,
    YawScalar = 17,
    BulkRead = 18,
}
///This in ticks per mm
pub enum EncoderResolution {
    SWINGARM_POD,
    FOURBAR,
    CUSTOM(f32)
}
#[derive(Eq, PartialEq)]
pub enum Pod {
    X,
    Y
}
#[repr(u32)]
#[derive(Copy, Clone, Debug)]
enum DeviceControl {
    RecalibrateImu       = 1 << 0,
    ResetPosAndImu       = 1 << 1,
    SetYEncoderReversed  = 1 << 2,
    SetYEncoderForward   = 1 << 3,
    SetXEncoderReversed  = 1 << 4,
    SetXEncoderForward   = 1 << 5,
}
impl ToLeBytes for DeviceControl {
    fn to_le_bytes_vec(self) -> Vec<u8> { (self as u32).to_le_bytes_vec() }
}