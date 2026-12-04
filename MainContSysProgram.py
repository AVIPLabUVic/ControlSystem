# Program running on Raspberry Pi to continously collect data, determine and control state of pump, and send data to the UI and external database.
# Last edited Dec 3rd, 2026 by Chris Rudzki

# To Control System via SSH:

# sudo systemctl stop avip.service
# sudo systemctl restart avip.service
# journalctl -u avip.service -f

PRESSURE_PORT = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_AL032NGM-if00-port0"
PUMP_PORT = "/dev/serial/by-id/usb-Prolific_Technology_Inc._USB-Serial_Controller_EQDAb2A8J14-if00-port0"

import paho.mqtt.client as mqtt
import json
import time
import ssl

import serial
import glob
import threading

from supabase import create_client, Client
from dotenv import load_dotenv
import os

load_dotenv()

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

lock = threading.Lock()

HIVE_MQ_HOST = os.getenv("HIVE_MQ_HOST")
PORT = 8883

USERNAME = os.getenv("HIVE_MQ_CRED_USERNAME")
PASSWORD = os.getenv("HIVE_MQ_CRED_PASSWORD")

SHELLY_TOPIC = "LabSPlug1/events/rpc"
COMMAND_TOPIC = "RPi/pump"

#PRESSURE_PORT = "/dev/ttyUSB0"
BAUD = 115200             # must match BAU setting

#PUMP_PORT = "/dev/ttyUSB1"
PUMP_BAUD = 9600              # must match Window 108 setting on the controller (default 9600)
ADDR = 0x80               # RS232 default address; use 0x80 + device_num for RS485

STX = 0x02
ETX = 0x03

BASE_DIR = "/sys/bus/w1/devices/"
device_folders = glob.glob(BASE_DIR + "28*")

STATUS_CODES = {
    0: "OK", 1: "Underrange", 2: "Overrange", 3: "Sensor error",
    4: "Sensor off", 5: "No sensor", 6: "ID error",
    7: "Error (BAG/BPG/HPG/BCG)",
}

ser_pressure = serial.Serial(
    port=PRESSURE_PORT,
    baudrate=BAUD,
    bytesize=serial.EIGHTBITS,
    parity=serial.PARITY_NONE,
    stopbits=serial.STOPBITS_ONE,
    timeout=2,
)

# check temperature sensors
if not device_folders:
    raise RuntimeError("No DS18B20 sensors found. Check wiring/pull-up resistor.")

if len(device_folders) < 2:
    raise RuntimeError(
        f"Expected 2 sensors, only found {len(device_folders)}. Check wiring."
    )

# Sort so the assignment to sensor 1 / sensor 2 is consistent across runs
device_folders = sorted(device_folders)

sensor_interior_folder = device_folders[0]
sensor_exterior_folder = device_folders[1]

# print("Found sensors:")
# print(f"  Interior sensor: {sensor_interior_folder.split('/')[-1]}")
# print(f"  Exterior sensor: {sensor_exterior_folder.split('/')[-1]}")


sensor_temp_interior = 0
sensor_temp_exterior = 0

current_pressure = 0
pump_power_by_minute = 0
minute_ts = 0

rPi_power_by_minute = 0
rPi_voltage = 0
pump_voltage = 0
is_pump_switch = 0

pump_power_accumulated = 0
rPi_power_accumulated = 0
last_inserted_time = 0
last_inserted_time_2 = 0

timer = 0

# is the pump on or off? 0 = off, 1 = on
pump_power_status = 0 

SHELLY_PREFIX = "LabSPlug1"
SHELLY_COMMAND_TOPIC = f"{SHELLY_PREFIX}/command/switch:0"
SHELLY_RPC_TOPIC = f"{SHELLY_PREFIX}/rpc"

def plug_pump_on():
    client.publish(SHELLY_COMMAND_TOPIC, "on", qos=1)
    print("Plug ON sent")

def plug_pump_off():
    client.publish(SHELLY_COMMAND_TOPIC, "off", qos=1)
    print("Plug OFF sent")

def plug_toggle():
    client.publish(SHELLY_COMMAND_TOPIC, "toggle", qos=1)
    print("Plug TOGGLE sent")

def plug_set_for(on: bool, seconds):
    msg = {
        "id": 1,
        "src": "RPi",
        "method": "Switch.Set",
        "params": {"id": 0, "on": on, "toggle_after": seconds},
    }
    client.publish(SHELLY_RPC_TOPIC, json.dumps(msg), qos=1)
    print(f"Plug {'ON' if on else 'OFF'} for {seconds}s sent")



def send(ser, win, write=False, data=""):
    ser.reset_input_buffer()
    ser.write(build_message_pump(win, write, data))
    r = ser.read(20)
    print(win, data, "->", r.hex(" ") if r else "NO REPLY")
    return r

def build_message_pump(window: str, write: bool, data: str = "") -> bytes:
    #Builds a Window-protocol message: STX+ADDR+WIN+COM+DATA+ETX+CRC
    com = "1" if write else "0"  # 0x31 = write, 0x30 = read
    body = bytes([STX, ADDR]) + window.encode("ascii") + com.encode("ascii") + data.encode("ascii") + bytes([ETX])

    # CRC = XOR of everything AFTER STX, including ETX
    crc = 0
    for b in body[1:]:
        crc ^= b
    crc_ascii = f"{crc:02X}".encode("ascii")  # hex-coded, two ASCII chars

    return body + crc_ascii
    

def on_connect(client, userdata, flags, rc):
    print(f"Connected with result code {rc}")
    client.subscribe([(SHELLY_TOPIC, 1), (COMMAND_TOPIC, 1)])
    print(f"Subscribed to {SHELLY_TOPIC}")

def on_publish(client, userdata, mid):
    # print(f"Published message {mid}")
    pass

def on_message(client, userdata, msg):
    # reads when a message is received on the shelly topic, determines message, stores varibles
    global pump_power_by_minute, minute_ts, pump_voltage, is_pump_switch, pump_power_status, manual_on, manual_dur  # plus your existing globals
    
    try:
        data = json.loads(msg.payload.decode())
    except json.JSONDecodeError:
        print(f"Non-JSON payload on {msg.topic}, skipping")
        return

    # Second type: {"on": true, "dur": 5}
    if "on" in data and "dur" in data:
        print(f"switching plug")
        with lock:
            manual_on = bool(data["on"])
            manual_dur = data["dur"]

            if manual_dur != None and manual_dur > 0:
                plug_set_for(manual_on, manual_dur)
            else:
                if manual_on:
                    plug_pump_on()
                    pump_power_status = 1
                else:
                    plug_pump_off()
                    pump_power_status = 0
             
        print(f"Got command: on={manual_on}, dur={manual_dur}")
        return  # done, don't run the code for the first type

    switch_data = data.get("params", {}).get("switch:0", {})
    aenergy = switch_data.get("aenergy")

    if aenergy is None:
        print(f"No aenergy data in message on topic {msg.topic}, skipping")
        return
    
    with lock:
        pump_power_by_minute = aenergy.get("by_minute", [None])[0]
        minute_ts = aenergy.get("minute_ts")
        pump_voltage = switch_data.get("voltage")
        is_pump_switch = 1
        print(f"GOT POWER pump_power_by_minute: {pump_power_by_minute}, minute_ts: {minute_ts}, voltage: {pump_voltage}, is_pump_switch: {is_pump_switch}")
        if pump_power_by_minute is not None and pump_power_by_minute > 0:
            pump_power_status = 1

def read_raw_temp(device_folder):
    # Read raw data file for one sensor
    device_file = device_folder + "/w1_slave"
    with open(device_file, "r") as f:
        lines = f.readlines()
    return lines

def read_temp_cel(device_folder):
    # Parse the raw file and return temperature in Celsius
    
    lines = read_raw_temp(device_folder)

    # First line should end in "YES" if the CRC checksum passed
    retries = 0
    while lines[0].strip()[-3:] != "YES" and retries < 5:
        time.sleep(0.2)
        lines = read_raw_temp(device_folder)
        retries += 1

    if lines[0].strip()[-3:] != "YES":
        return None  # bad reading, checksum failed repeatedly

    
    equals_pos = lines[1].find("t=")
    if equals_pos == -1:
        return None

    temp_string = lines[1][equals_pos + 2:]
    temp_c = float(temp_string) / 1000.0
    return temp_c


def readTemp():
    # contunously read temperature from the two sensors and store variables
    global sensor_temp_interior, sensor_temp_exterior

    try:
        while True:
            
            # if read_temp_cel(sensor_interior_folder) is not None, replace varible
            
            with lock:
                if read_temp_cel(sensor_interior_folder) is not None:
                    sensor_temp_interior = read_temp_cel(sensor_interior_folder)
                if read_temp_cel(sensor_exterior_folder) is not None:
                    sensor_temp_exterior = read_temp_cel(sensor_exterior_folder)
                
                if sensor_temp_interior is not None:
                    f1 = sensor_temp_interior * 9 / 5 + 32

                    # print(f"Interior sensor 1: {sensor_temp_interior:.2f}°C  ({f1:.2f}°F)")
                else:
                    print("Interior sensor 1: read failed")

                if sensor_temp_exterior is not None:
                    f2 = sensor_temp_exterior * 9 / 5 + 32

                    # print(f"Exterior sensor 2: {sensor_temp_exterior:.2f}°C  ({f2:.2f}°F)")
                else:
                    print("Exterior sensor 2: read failed")

                # print("-" * 40)
            
            time.sleep(1)

    except Exception as e:
        print("error", e)

def start_com_mode(interval_code: int = 0): 
    #interval_code: 0=100ms, 1=1s, 2=1min

    ser_pressure.reset_input_buffer()
    time.sleep(0.1)  # small pause to let buffer settle
    ser_pressure.reset_input_buffer()  # clear again after the pause
    ser_pressure.write(f"COM,{interval_code}\r\n".encode("ascii"))
    ack = ser_pressure.read(10)  # read raw bytes, not readline (avoids decode issues on \x00)
    
    if b"\x06" not in ack:
        raise RuntimeError(f"COM command not acknowledged: {ack!r}")
    print("COM mode started, streaming begins now...")

def parse_com_line(raw: str):
    parts = raw.strip().split(",")
    if len(parts) != 6:
        return None
    channels = []
    for i in range(3):
        status_code = int(parts[i * 2])
        try:
            value = float(parts[i * 2 + 1])
        except ValueError:
            value = None
        channels.append({
            "channel": i + 1,
            "status": STATUS_CODES.get(status_code, "Unknown"),
            "status_code": status_code,
            "pressure": value,
        })
    return channels

def sci_to_decimal(base, exponent):
    return base * (10 ** exponent)

def readPressure():
    #continuously read pressure from the sensor and store variable
    global current_pressure

    start_com_mode(interval_code=1)  # 1 second interval

    try:
        while True:
            
            line = ser_pressure.readline().decode("ascii", errors="ignore")
            if not line.strip():
                continue
            data = parse_com_line(line)
            # varify that data is a array,
            # manipulate data 0,1 values to compare and use peicewise function to
            # determine, store current pressure

            if data is None:
                print(f"Invalid line: {line.strip()}")
                continue

            if data[0] and data[1]:

                with lock:
                    
                    if data[0]['pressure'] > 1000:
                        current_pressure = data[1]['pressure']
                    else:
                        current_pressure = data[0]['pressure']

    except KeyboardInterrupt:
        pass
    finally:
        ser_pressure.close()


def autoPump():

    # plug_pump_off()
    # time.sleep(5)
    
    # plug_pump_on()
    # time.sleep(5)

    # plug_pump_off()
    # time.sleep(5)
    
    # plug_pump_on()





    # with serial.Serial(PUMP_PORT, PUMP_BAUD, timeout=1) as ser:
    #     send(ser, "008", True, "0")   # serial mode
    #     send(ser, "008")              # read back: expect 0
    #     send(ser, "000")              # read back: start/stop state
    #     send(ser, "205")              # status: 0 stop, 4 braking, 5 normal
    #     send(ser, "203")              # driving frequency in Hz
    #     send(ser, "226")              # rotation, rpm
    #     time.sleep(10)
    #     send(ser, "205")              # status: 0 stop, 4 braking, 5 normal


    #     send(ser, "000", True, "0")   # stop
    #     for _ in range(10):
    #         send(ser, "205")
    #         send(ser, "203")
    #         # send(ser, "000")
    #         time.sleep(3)
    #         # Continuously check the temperature and pressure readings to control the pump

    #---

    # with lock:

    #     ser = serial.Serial(PUMP_PORT, PUMP_BAUD, timeout=1)

    #     #set serial mode
    #     msg = bytes([0x02, 0x80, 0x30, 0x30, 0x38, 0x31, 0x30, 0x03, 0x42, 0x41])
    #     ser.write(msg)
    #     time.sleep(1)

    #     response = ser.read(30)  # read whatever comes back

    #     print("serial switch complete. Response:", response)

    
    #     #start pump
    #     msg = bytes([0x02, 0x80, 0x30, 0x30, 0x30, 0x31, 0x31, 0x03, 0x42, 0x33])
    #     ser.write(msg)

    #     response = ser.read(30)  # read whatever comes back

    #     print("start pump complete. Response:", response)

    
        # time.sleep(6)
    
        # #stop pump
        # msg = bytes([0x02, 0x80, 0x30, 0x30, 0x30, 0x31, 0x30, 0x03, 0x42, 0x32])
        # ser.write(msg)
    
        # time.sleep(0.05)
        # response = ser.read(30)  # read whatever comes back

        # print("Auto pump test complete. Response:", response)


#----



    # while True:

    #      with lock:

    #         ser2 = serial.Serial(PUMP_PORT, PUMP_BAUD, timeout=1)
    #         time.sleep(2)

    #         resp = start_pump(ser2)
    #         print("Start response:", interpret_ack(resp), resp)
            
    #         time.sleep(5)
            
    #         status = read_pump_status(ser2)
    #         print("Status response:", status)

    #         time.sleep(10)

    #         resp = stop_pump(ser2)
    #         print("Stop response:", interpret_ack(resp), resp)


    # pass
    # # print("IN AUTO PUMP new")

    # with lock:
    #     ser_pump = serial.Serial(PUMP_PORT, PUMP_BAUD, timeout=1)
    #     time.sleep(2)

    #     resp008 = send_command_pump(ser_pump, "008", write=True, data="0") 
    #     #what is this? changing the pump status??

    #     # print("Serial mode switch response:", interpret_ack(resp008), resp008)

    #     time.sleep(2)
        
    #     resp = start_pump(ser_pump)
    #     # print("Start response:", interpret_ack(resp), resp)
                
    #     time.sleep(5)
                
    #     status = read_pump_status(ser_pump)
    #     # print("Status response:", status)
    
    #     time.sleep(10)

    #     resp = stop_pump(ser_pump)
    #     #  print("Stop response:", interpret_ack(resp), resp)
                        
    #     time.sleep(5)
        
    #     status = read_pump_status(ser_pump)
    #     # print("Status response:", status)

    #         # if temp varibles
    #             #turn pump on

    #         # else
    #             # turn pump off
    #         #TEST

    #         #turn pump on, turn on again, turn off
    pass


def manualPump():
    # Continuously check for manual control messages from the MQTT topic to control the pump

    #with lock:
        # check mqtt messages
        # control pump on/off based on mqtt messages
    pass



def sendPackage():
    # Continuously send data to the MQTT topic and Supabase database
    global last_inserted_time, last_inserted_time_2, pump_power_by_minute, pump_power_accumulated, rPi_power_accumulated, sensor_temp_exterior, sensor_temp_interior, minute_ts, pump_voltage, is_pump_switch, current_pressure, timer, rPi_power_by_minute, rPi_voltage, pump_power_status
    
    while True:
        with lock:

            if time.time() - last_inserted_time_2 >= 1:
                
                last_inserted_time_2 = time.time()
                # print(f"is pump switch! : {is_pump_switch}")
                payload = {
                    "pumpPower": pump_power_by_minute,
                    "rPiPower": rPi_power_by_minute,
                    # "pumpPower": 26,
                    # "rPiPower": 20,
                    "pumpVoltage": pump_voltage,
                    "rPiVoltage": rPi_voltage,
                    "externalTemp": sensor_temp_exterior,
                    "internalTemp": sensor_temp_interior,
                    "vipPressure": current_pressure,
                    "new_pump_power_data": is_pump_switch,
                    "timestamp": time.time(),
                    "pumpPowerStatus": pump_power_status
                }

                client.publish("RPi/payload", json.dumps(payload), qos=1)
                # print(f"Published to MQTT: {payload}")

                if is_pump_switch:
                    # print(f"pump switch detected: {pump_power_by_minute}, pump power accumulated: {pump_power_accumulated}")

                    is_pump_switch = 0
                    pump_power_accumulated = pump_power_accumulated + pump_power_by_minute
                    rPi_power_accumulated = rPi_power_accumulated + rPi_power_by_minute

                    print(f"pump switch detected: {pump_power_by_minute}, pump power accumulated: {pump_power_accumulated}")

                    if pump_power_accumulated <= 0:
                        pump_power_status = 0


            if time.time() - last_inserted_time >= 300: # 300
                print("sending to supabase")
                
                last_inserted_time = time.time()
                print(f"NOW SENDING: Full Pump Power Accumulated: {current_pressure}, ")

                payload_server = {
                    "pumpPower": pump_power_accumulated,
                    "rPiPower": rPi_power_accumulated,
                    #"pumpPower": 10,
                    #"rPiPower": 12,
                    "pumpVoltage": pump_voltage,
                    "rPiVoltage": rPi_voltage,
                    "externalTemp": sensor_temp_exterior,
                    "internalTemp": sensor_temp_interior,
                    "vipPressure": current_pressure,
                    "new_pump_power_data": is_pump_switch,
                }
                
                try:
                    response = supabase.table("Cont_Sys_Table").insert({
                    "data_point": payload_server
                    }).execute()
                    print("supabase response: ", response.data)
                except Exception as e:
                    print("SUPABASE INSERT FAILED:", repr(e))
                
                pump_power_accumulated = 0
                rPi_power_accumulated = 0

        timer += 1


# start MQTT client and connect to HiveMQ

client = mqtt.Client()
client.on_connect = on_connect
client.on_publish = on_publish
client.on_message = on_message
client.username_pw_set(USERNAME, PASSWORD)
client.tls_set(tls_version=ssl.PROTOCOL_TLS_CLIENT)  # HiveMQ requires TLS
client.connect(HIVE_MQ_HOST, PORT, 60)
client.loop_start()

#start threads for reading temperature, pressure, sending data, and controlling the pump

tempatureRecThread = threading.Thread(target=readTemp)
sendPackageThread = threading.Thread(target=sendPackage)
pressureReadThread = threading.Thread(target=readPressure)

autoPumpThread = threading.Thread(target=autoPump)
# manualPumpThread = threading.Thread(target=manualPump)

tempatureRecThread.start()
sendPackageThread.start()
pressureReadThread.start()

autoPumpThread.start()
# manualPumpThread.start()

