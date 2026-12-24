/*
 * Copyright 2012 - 2025 Anton Tananaev (anton@traccar.org)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.traccar.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.traccar.BaseProtocolDecoder;
import org.traccar.session.DeviceSession;
import org.traccar.NetworkMessage;
import org.traccar.Protocol;
import org.traccar.config.Keys;
import org.traccar.handler.events.AlcoholEventHandler;
import org.traccar.helper.BitUtil;
import org.traccar.helper.Checksum;
import org.traccar.helper.Parser;
import org.traccar.helper.PatternBuilder;
import org.traccar.helper.UnitsConverter;
import org.traccar.model.CellTower;
import org.traccar.model.Network;
import org.traccar.model.Position;
import org.traccar.model.WifiAccessPoint;

import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

public class MeitrackProtocolDecoder extends BaseProtocolDecoder {

    private ByteBuf photo;

    public MeitrackProtocolDecoder(Protocol protocol) {
        super(protocol);
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(MeitrackProtocolDecoder.class);

    private static final int RAW_ADC_BATTERY_THRESHOLD = 1000;

    // TACs of the XS.Smart Alpha MDVR (Meitrack MD500/MD500S) fleet; these units wire ignition to input 2
    private static final int MDVR_BATTERY_LEVEL_MAX = 100;

    private static final Set<String> MDVR_IMEI_PREFIXES = Set.of("869409", "861778", "864281");

    private static final Pattern PATTERN = new PatternBuilder()
            .text("$$").expression(".")          // flag
            .number("d+,")                       // length
            .number("(d+),")                     // imei
            .number("xxx,")                      // command
            .number("d+,").optional()
            .number("(d+),")                     // event
            .number("(-?d+.d+),")                // latitude
            .number("(-?d+.d+),")                // longitude
            .number("(dd)(dd)(dd)")              // date (yymmdd)
            .number("(dd)(dd)(dd),")             // time (hhmmss)
            .number("([AV]),")                   // validity
            .number("(d+),")                     // satellites
            .number("(d+),")                     // rssi
            .number("(d+.?d*),")                 // speed
            .number("(d+),")                     // course
            .number("(d+.?d*),")                 // hdop
            .number("(-?d+),")                   // altitude
            .number("(d+),")                     // odometer
            .number("(d+),")                     // runtime
            .number("(d+)|")                     // mcc
            .number("(d+)|")                     // mnc
            .number("(x+)?|")                    // lac
            .number("(x+)?,")                    // cid
            .number("(xx)")                      // input
            .number("(xx),")                     // output
            .groupBegin()
            .number("(d+.d+)|")                  // battery
            .number("(d+.d+)|")                  // power
            .number("d+.d+|")                    // rtc voltage
            .number("d+.d+|")                    // mcu voltage
            .number("d+.d+,")                    // gps voltage
            .or()
            .number("(x+)?|")                    // adc1
            .number("(x+)?|")                    // adc2
            .number("(x+)?|")                    // adc3
            .number("(x+)|")                     // battery
            .number("(x+)?,")                    // power
            .groupEnd()
            .groupBegin()
            .expression("([^,]+)?,").optional()  // event specific
            .expression("([^,]*)?,")              // sensor optional
            .number("(d+)?,")                    // protocol
            .number("(x{4})?")                   // fuel
            .groupBegin()
            .number(",(x{6}(?:\\|x{6})*)?")      // temperature
            .groupBegin()
            .number(",(d+)")                     // data count
            .expression(",([^*]*)")              // data
            .groupEnd("?")
            .groupEnd("?")
            .or()
            .any()
            .groupEnd()
            .text("*")
            .number("xx")
            .text("\r\n").optional()
            .compile();

    private String decodeAlarm(int event) {
        return switch (event) {
            case 1 -> Position.ALARM_SOS;
            case 17 -> Position.ALARM_LOW_BATTERY;
            case 18 -> Position.ALARM_LOW_POWER;
            case 19 -> Position.ALARM_OVERSPEED;
            case 20 -> Position.ALARM_GEOFENCE_ENTER;
            case 21 -> Position.ALARM_GEOFENCE_EXIT;
            case 22 -> Position.ALARM_POWER_RESTORED;
            case 23 -> Position.ALARM_POWER_CUT;
            case 28 -> Position.ALARM_GPS_ANTENNA_CUT;
            case 36 -> Position.ALARM_TOW;
            case 40 -> Position.ALARM_POWER_OFF;
            case 44 -> Position.ALARM_JAMMING;
            case 50, 51, 137 -> Position.ALARM_TEMPERATURE;
            case 54 -> Position.ALARM_FUEL_LEAK;
            case 78 -> Position.ALARM_ACCIDENT;
            case 81 -> Position.ALARM_REMOVING;
            case 90, 91 -> Position.ALARM_CORNERING;
            case 129 -> Position.ALARM_BRAKING;
            case 130 -> Position.ALARM_ACCELERATION;
            case 131 -> Position.ALARM_HIGH_RPM;
            case 133 -> Position.ALARM_IDLE;
            case 135 -> Position.ALARM_FATIGUE_DRIVING;
            case 140 -> Position.ALARM_FAULT;
            default -> null;
        };
    }

    // event names from the MEITRACK GPRS protocol event code table; periodic reports (31, 33, 34, 35)
    // are left out to keep regular positions small
    private static String decodeEventName(int event) {
        return switch (event) {
            case 1 -> "sos";
            case 2 -> "input2Active";
            case 3 -> "input3Active";
            case 4 -> "input4Active";
            case 5 -> "input5Active";
            case 9 -> "input1Inactive";
            case 10 -> "input2Inactive";
            case 11 -> "input3Inactive";
            case 12 -> "input4Inactive";
            case 13 -> "input5Inactive";
            case 17 -> "lowBattery";
            case 18 -> "lowExternalPower";
            case 19 -> "speeding";
            case 20 -> "enterGeofence";
            case 21 -> "exitGeofence";
            case 22 -> "externalPowerOn";
            case 23 -> "externalPowerCut";
            case 24 -> "gpsSignalLost";
            case 25 -> "gpsSignalRecovery";
            case 26 -> "enterSleep";
            case 27 -> "exitSleep";
            case 28 -> "gpsAntennaCut";
            case 29 -> "deviceReboot";
            case 32 -> "headingChange";
            case 36 -> "tow";
            case 37 -> "driverChanged";
            case 39 -> "picture";
            case 40 -> "powerOff";
            case 41 -> "stopMoving";
            case 42 -> "startMoving";
            case 44 -> "gsmJammed";
            case 50 -> "temperatureHigh";
            case 51 -> "temperatureLow";
            case 52 -> "fuelFull";
            case 53 -> "fuelEmpty";
            case 54 -> "fuelStolen";
            case 56 -> "armed";
            case 57 -> "disarmed";
            case 58 -> "stealing";
            case 63 -> "gsmNoJamming";
            case 78 -> "impact";
            case 81 -> "dropOff";
            case 90 -> "sharpTurnLeft";
            case 91 -> "sharpTurnRight";
            case 114 -> "fatigueDriving";
            case 129 -> "harshBraking";
            case 130 -> "harshAcceleration";
            case 131 -> "rpmOverSpeed";
            case 132 -> "rpmNormal";
            case 133 -> "parkingOvertime";
            case 134 -> "parkingOvertimeRecovery";
            case 135 -> "fatigueDriving";
            case 136 -> "fatigueRestOvertime";
            case 137 -> "engineOverheat";
            case 138 -> "speedNormal";
            case 139 -> "maintenance";
            case 140 -> "engineError";
            case 141 -> "readyStatusError";
            case 142 -> "healthInspect";
            case 143 -> "lowFuel";
            default -> null;
        };
    }

    private void decodeTrailer(Position position, int event) {
        if (event == 2) {
            position.set("trailer", true);
        } else if (event == 10) {
            position.set("trailer", false);
        }
    }

    private int getIgnitionBit(DeviceSession deviceSession, String sentence) {
        // T366 installations wire ignition to input 2 (bit 1), other models to input 3 (bit 2)
        String model = Objects.requireNonNullElse(getDeviceModel(deviceSession), "").toUpperCase();
        if (model.isEmpty()) {
            return isT366Sentence(sentence) ? 1 : 2;
        }
        return model.startsWith("T366") ? 1 : 2;
    }

    // MDVR (Meitrack MD500/MD500S): device model starting with "MD", or no model and an MDVR IMEI prefix.
    // In binary (CCE) messages MDVR wires ignition to input 2 (bit 1) and reports 0x19 as a battery level,
    // matching the legacy xs01 gateway; other devices keep input 3 (bit 2) and 0x19 as volts * 100
    private boolean isMdvr(DeviceSession deviceSession, String imei) {
        String model = Objects.requireNonNullElse(getDeviceModel(deviceSession), "").toUpperCase();
        if (model.isEmpty()) {
            return isMdvrImei(imei);
        }
        return model.startsWith("MD");
    }

    static boolean isMdvrImei(String imei) {
        return imei != null && imei.length() >= 6 && MDVR_IMEI_PREFIXES.contains(imei.substring(0, 6));
    }

    // T366 reports protocol version 3 in the 22nd field of AAA messages
    // (T333/T388/T330G report 1 or 108), so it can be recognised without a device model
    static boolean isT366Sentence(String sentence) {
        String[] fields = sentence.split(",", 23);
        return fields.length >= 22 && fields[2].equals("AAA") && fields[21].equals("3");
    }

    private Position decodeRegular(Channel channel, SocketAddress remoteAddress, ByteBuf buf) {
        String original = buf.toString(StandardCharsets.US_ASCII);
        LOGGER.debug("MSG decodeRegular: " + original);
        Parser parser = new Parser(PATTERN, original);
        if (!parser.matches()) {
            return null;
        }

        Position position = new Position(getProtocolName());

        String imei = parser.next();
        DeviceSession deviceSession = getDeviceSession(channel, remoteAddress, imei);
        if (deviceSession == null) {
            return null;
        }
        LOGGER.debug("Device model: " + Objects.requireNonNullElse(getDeviceModel(deviceSession), "").toUpperCase());
        position.setDeviceId(deviceSession.getDeviceId());

        int event = parser.nextInt();
        position.set(Position.KEY_EVENT, event);
        position.set("eventName", decodeEventName(event));
        position.addAlarm(decodeAlarm(event));
        decodeTrailer(position, event);

        position.setLatitude(parser.nextDouble());
        position.setLongitude(parser.nextDouble());

        position.setTime(parser.nextDateTime());

        position.setValid(parser.next().equals("A"));

        position.set(Position.KEY_SATELLITES, parser.nextInt());
        int rssi = parser.nextInt();

        position.setSpeed(UnitsConverter.knotsFromKph(parser.nextDouble()));
        position.setCourse(parser.nextDouble());

        position.set(Position.KEY_HDOP, parser.nextDouble());

        position.setAltitude(parser.nextDouble());

        position.set(Position.KEY_ODOMETER, parser.nextLong());
        position.set("runtime", parser.next());

        int mcc = parser.nextInt();
        int mnc = parser.nextInt();
        int lac = parser.nextHexInt(0);
        int cid = parser.nextHexInt(0);
        if (mcc != 0 && mnc != 0) {
            position.setNetwork(new Network(CellTower.from(mcc, mnc, lac, cid, rssi)));
        }
        int input = parser.nextHexInt();
        position.set(Position.KEY_INPUT, input);
        position.set(Position.KEY_IGNITION, BitUtil.check(input, getIgnitionBit(deviceSession, original)));
        position.set(Position.KEY_OUTPUT, parser.nextHexInt());

        if (parser.hasNext(2)) {

            position.set(Position.KEY_BATTERY, parser.nextDouble());
            position.set(Position.KEY_POWER, parser.nextDouble());

        } else {

            for (int i = 1; i <= 3; i++) {
                position.set(Position.PREFIX_ADC + i, parser.nextHexInt());
            }

            switch (Objects.requireNonNullElse(getDeviceModel(deviceSession), "").toUpperCase()) {
                case "MVT340", "MVT380" -> {
                    position.set(Position.KEY_BATTERY, parser.nextHexInt() * 3.0 * 2.0 / 1024.0);
                    position.set(Position.KEY_POWER, parser.nextHexInt(0) * 3.0 * 16.0 / 1024.0);
                }
                case "MT90" -> {
                    position.set(Position.KEY_BATTERY, parser.nextHexInt() * 3.3 * 2.0 / 4096.0);
                    position.set(Position.KEY_POWER, parser.nextHexInt(0));
                }
                case "T1", "T3", "MVT100", "MVT600", "MVT800", "TC68", "TC68S" -> {
                    position.set(Position.KEY_BATTERY, parser.nextHexInt() * 3.3 * 2.0 / 4096.0);
                    position.set(Position.KEY_POWER, parser.nextHexInt(0) * 3.3 * 16.0 / 4096.0);
                }
                default -> {
                    int battery = parser.nextHexInt();
                    int power = parser.nextHexInt(0);
                    if (battery > RAW_ADC_BATTERY_THRESHOLD) {
                        // old firmware (e.g. T1) reports raw 12-bit ADC values instead of volts * 100;
                        // a backup battery cannot exceed ~4.3 V (430), so a larger value must be raw ADC
                        position.set(Position.KEY_BATTERY, battery * 3.3 * 2.0 / 4096.0);
                        position.set(Position.KEY_POWER, power * 3.3 * 16.0 / 4096.0);
                    } else {
                        position.set(Position.KEY_BATTERY, battery / 100.0);
                        position.set(Position.KEY_POWER, power / 100.0);
                    }
                }
            }

        }

        String eventData = parser.next();
        if (eventData != null && !eventData.isEmpty()) {
            LOGGER.debug("MSG eventData: " + eventData);
            switch (event) {
                case 37 -> {
                    String driverData = eventData
                                    .trim()
                                    .replace(" ", "")
                                    .replace("\r", "")
                                    .replace("|", "");
                    position.set(Position.KEY_DRIVER_UNIQUE_ID, driverData);
                }
                case 114 -> {
                    // fatigue driving (T330G): <flag>|<fatigue type>|<driver id>
                    String[] fatigue = eventData.split("\\|");
                    if (fatigue.length == 3) {
                        position.addAlarm(Position.ALARM_FATIGUE_DRIVING);
                        position.set("fatigueType", fatigue[1]);
                        if (!fatigue[2].isEmpty()) {
                            position.set(Position.KEY_DRIVER_UNIQUE_ID, fatigue[2].trim());
                        }
                    } else {
                        position.set("eventData", eventData);
                    }
                }
                default -> position.set("eventData", eventData);
            }
        }

        // sensorMagnetic
        if (parser.hasNext()) {
            String sensorMagnetic = parser.next();
            LOGGER.debug("MSG sensorMagnetic: " + sensorMagnetic);
            // Handle single numeric value or pipe-separated values
            if (sensorMagnetic.contains("|")) {
                String[] mag = sensorMagnetic.split("\\|");
                if (mag.length > 3) {
                    position.set("mgState", mag[0]);
                    position.set("mgForward", mag[1]);
                    position.set("mgBackward",  mag[2]);
                    position.set("mgRpm",  mag[3]);
                    if (mag.length > 4) {
                        position.set("mgInterval",  mag[4]);
                        position.set("mgCount60", mag[5]);
                        position.set("mgCount30", mag[6]);
                        position.set("mgCount5", mag[7]);
                    }
                }
            } else {
                // Single value case (like "108")
                try {
                    position.set("mgState", Integer.parseInt(sensorMagnetic));
                } catch (NumberFormatException e) {
                    LOGGER.warn("Failed to parse magnetic sensor value: " + sensorMagnetic);
                }
            }
        }

        int protocol = parser.nextInt(0);

        if (parser.hasNext()) {
            String fuel = parser.next();
        if (fuel != null && fuel.length() >= 4) {
        position.set(Position.KEY_FUEL_LEVEL,
            Integer.parseInt(fuel.substring(0, 2), 16)
                + Integer.parseInt(fuel.substring(2), 16) * 0.01);
        }
        }

        boolean hasTemperature = false;
        if (parser.hasNext()) {
            String temps = parser.next();
            if (temps != null && !temps.isEmpty()) {
                String[] tempList = temps.split("\\|");
                // several sensors may report the same index (e.g. 002357|00233E); in that case number
                // them by position in the list, like the legacy xsense gateway (TEP|t1|t2|...)
                Set<Integer> seenIndexes = new HashSet<>();
                boolean positional = false;
                for (String temp : tempList) {
                    if (temp.length() >= 6 && !seenIndexes.add(Integer.parseInt(temp.substring(0, 2), 16))) {
                        positional = true;
                    }
                }
                int sensorNumber = 0;
                for (String temp : tempList) {
                    if (temp.length() < 6) { // expect at least index (2) + value (4)
                        continue;
                    }
                    hasTemperature = true;
                    int index = positional ? sensorNumber : Integer.parseInt(temp.substring(0, 2), 16);
                    sensorNumber += 1;
                    if (protocol >= 3 && protocol < 100) {
                        double value = (short) Integer.parseInt(temp.substring(2, 6), 16);
                        position.set(Position.PREFIX_TEMP + index, value * 0.01);
                    } else {
                        // T1/T333 (including xsense firmware protocol 108): integer byte + fraction byte,
                        // high bit of the integer byte is the sign (range -127 to +127)
                        int integer = Integer.parseInt(temp.substring(2, 4), 16);
                        double value = (integer & 0x7F) + Integer.parseInt(temp.substring(4, 6), 16) * 0.01;
                        position.set(Position.PREFIX_TEMP + index, (integer & 0x80) != 0 ? -value : value);
                    }
                }
            }
        }

        if (parser.hasNext(2)) {
            parser.nextInt(); // count
            decodeDataFields(position, parser.next().split(","));
        }

        // ------------------------------------------------------------
        // Post-processing for extended ASCII segments not covered by regex
        // Examples of tail segments:
        //   ... ,0|0007|0000|0000|0000|0000,ACC|118|160,BUF|0|8192*20
        //   ... ,0|0007|0000|0000|0000|0000,ACC|174|210,BUF|104|8192*11
        // Where:
        //   Previous token before ACC| is extended IO mask set (second element = 16-bit hex bitmask -> ioA84Raw)
        //   ACC|X|Y contains ACC status / voltages (optional handling placeholder)
        //   BUF|remaining|capacity contains remaining cached records on device (cacheRemaining)
        try {
            int asterisk = original.indexOf('*');
            if (asterisk > 0) {
                String core = original.substring(0, asterisk); // exclude checksum
                // Skip initial '$$' header part when splitting
                int firstComma = core.indexOf(',');
                if (firstComma > 0) {
                    String payload = core.substring(firstComma + 1);
                    String[] tokens = payload.split(",");
                    for (int i = 0; i < tokens.length; i++) {
                        String token = tokens[i];
                        if (token.startsWith("ACC|")) {
                            // Previous token should be IO raw block
                            if (i > 0) {
                                String ioBlock = tokens[i - 1];
                                // Expect format like 0|0007|0000|0000|0000|0000
                                if (ioBlock.contains("|")) {
                                    String[] parts = ioBlock.split("\\|");
                                    if (parts.length >= 2 && parts[1].matches("(?i)[0-9a-f]{4}")) {
                                        try {
                                            int raw = Integer.parseInt(parts[1], 16);
                                            position.set("ioA84Raw", raw);
                                            String binary = String.format("%16s",
                                                            Integer.toBinaryString(raw)).replace(' ', '0');
                                            position.set("ioA84Bits", binary);
                                        } catch (NumberFormatException ignored) { }
                                    }
                                }
                            }
                            // Optionally parse ACC voltages / status
                            String[] accParts = token.split("\\|");
                            if (accParts.length >= 2) {
                                position.set("accLabel", accParts[0]); // usually 'ACC'
                                if (accParts.length >= 2) {
                                    position.set("accValue1", accParts[1]);
                                }
                                if (accParts.length >= 3) {
                                    position.set("accValue2", accParts[2]);
                                }
                            }
                        } else if (token.startsWith("BUF|")) {
                            String[] bufParts = token.split("\\|");
                            if (bufParts.length >= 2) {
                                try {
                                    long remaining = Long.parseLong(bufParts[1]);
                                    position.set("cacheRemaining", remaining);
                                } catch (NumberFormatException ignored) { }
                            }
                            if (bufParts.length >= 3) {
                                try {
                                    long capacity = Long.parseLong(bufParts[2]);
                                    position.set("cacheCapacity", capacity);
                                } catch (NumberFormatException ignored) { }
                            }
                        }
                    }
                }
            }
        } catch (Exception e) {
            LOGGER.warn("Extended ASCII tail parse failed: {}", e.getMessage());
        }

        handleSensorSn(channel, remoteAddress, deviceSession, imei, position, hasTemperature);

        return position;
    }

    public static final String KEY_TEMP_SN = "tempSn";

    private static final class SensorSnState {
        private String sn;
        private Long requested;
        private Long pending;
        private Boolean temperature;
    }

    private final Map<Long, SensorSnState> sensorSnStates = new ConcurrentHashMap<>();

    private static final long SENSOR_SN_TIMEOUT = 60 * 1000;

    /**
     * Temperature sensor SN is used to pair tractor and trailer devices sharing the same sensor. AAA data does not
     * include the SN, so C42 is requested on connect, every interval and when temperature data appears. No C42 reply
     * within timeout, or temperature data disappearing, means the sensor is disconnected and empty SN is reported.
     */
    private void handleSensorSn(
            Channel channel, SocketAddress remoteAddress, DeviceSession deviceSession, String imei,
            Position position, boolean hasTemperature) {

        long interval = getConfig().getLong(Keys.PROTOCOL_SENSOR_SN_INTERVAL.withPrefix(getProtocolName())) * 1000;
        if (interval <= 0) {
            return;
        }

        long now = System.currentTimeMillis();
        SensorSnState state = sensorSnStates.computeIfAbsent(deviceSession.getDeviceId(), k -> new SensorSnState());
        Boolean hadTemperature = state.temperature;
        state.temperature = hasTemperature;

        if (state.pending != null && now - state.pending > SENSOR_SN_TIMEOUT) {
            state.sn = "";
            state.pending = null;
        }
        if (Boolean.TRUE.equals(hadTemperature) && !hasTemperature) {
            state.sn = "";
        }

        boolean temperatureAppeared = Boolean.FALSE.equals(hadTemperature) && hasTemperature;
        if (channel != null && (state.requested == null || now - state.requested >= interval || temperatureAppeared)) {
            String request = String.format("@@%c%02d,%s,C42*",
                    MeitrackProtocolEncoder.randomASCII(), 1 + imei.length() + 1 + 3 + 5, imei);
            request += Checksum.sum(request) + "\r\n";
            channel.writeAndFlush(new NetworkMessage(request, remoteAddress));
            state.requested = now;
            if (state.pending == null) {
                state.pending = now;
            }
        }

        if (state.sn != null) {
            position.getAttributes().put(KEY_TEMP_SN, state.sn); // empty value means sensor disconnected
        }
    }

    private void decodeDataFields(Position position, String[] values) {

        if (values.length > 1 && !values[1].isEmpty()) {
            position.set("tempData", values[1]);
        }

        if (values.length > 5 && !values[5].isEmpty()) {
            String[] data = values[5].split("\\|");
            boolean started = data[0].charAt(1) == '0';
            position.set("taximeterOn", started);
            position.set("taximeterStart", data[1]);
            if (data.length > 2) {
                position.set("taximeterEnd", data[2]);
                position.set("taximeterDistance", Integer.parseInt(data[3]));
                position.set("taximeterFare", Integer.parseInt(data[4]));
                position.set("taximeterTrip", data[5]);
                position.set("taximeterWait", data[6]);
            }
        }

    }

    private List<Position> decodeBinaryC(Channel channel, SocketAddress remoteAddress, ByteBuf buf) {
        LOGGER.debug("MSG decodeBinaryC");
        List<Position> positions = new LinkedList<>();

        String flag = buf.toString(2, 1, StandardCharsets.US_ASCII);
        int index = buf.indexOf(buf.readerIndex(), buf.writerIndex(), (byte) ',');

        String imei = buf.toString(index + 1, 15, StandardCharsets.US_ASCII);
        DeviceSession deviceSession = getDeviceSession(channel, remoteAddress, imei);
        if (deviceSession == null) {
            return null;
        }

        buf.skipBytes(index + 1 + 15 + 1 + 3 + 1 + 2 + 2 + 4);

        while (buf.readableBytes() >= 0x34) {

            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());

            position.set(Position.KEY_EVENT, buf.readUnsignedByte());

            position.setLatitude(buf.readIntLE() * 0.000001);
            position.setLongitude(buf.readIntLE() * 0.000001);

            position.setTime(new Date((946684800 + buf.readUnsignedIntLE()) * 1000)); // 946684800 = 2000-01-01

            position.setValid(buf.readUnsignedByte() == 1);

            position.set(Position.KEY_SATELLITES, buf.readUnsignedByte());
            int rssi = buf.readUnsignedByte();

            position.setSpeed(UnitsConverter.knotsFromKph(buf.readUnsignedShortLE()));
            position.setCourse(buf.readUnsignedShortLE());

            position.set(Position.KEY_HDOP, buf.readUnsignedShortLE() * 0.1);

            position.setAltitude(buf.readUnsignedShortLE());

            position.set(Position.KEY_ODOMETER, buf.readUnsignedIntLE());
            position.set("runtime", buf.readUnsignedIntLE());

            position.setNetwork(new Network(CellTower.from(
                    buf.readUnsignedShortLE(), buf.readUnsignedShortLE(),
                    buf.readUnsignedShortLE(), buf.readUnsignedShortLE(),
                    rssi)));

            position.set(Position.KEY_STATUS, buf.readUnsignedShortLE());

            position.set(Position.PREFIX_ADC + 1, buf.readUnsignedShortLE());
            position.set(Position.KEY_BATTERY, buf.readUnsignedShortLE() * 0.01);
            position.set(Position.KEY_POWER, buf.readUnsignedShortLE());

            buf.readUnsignedIntLE(); // geo-fence

            // Detect offline batch data based on time gap (using BaseProtocolDecoder helper)
            detectOfflineBatch(position);

            positions.add(position);
        }

        if (channel != null) {
            StringBuilder command = new StringBuilder("@@");
            command.append(flag).append(27 + positions.size() / 10).append(",");
            command.append(imei).append(",CCC,").append(positions.size()).append("*");
            command.append(Checksum.sum(command.toString()));
            command.append("\r\n");
            channel.writeAndFlush(new NetworkMessage(command.toString(), remoteAddress));
        }

        return positions;
    }

    private List<Position> decodeBinaryE(Channel channel, SocketAddress remoteAddress, ByteBuf buf) {
        LOGGER.debug("MSG decodeBinaryE");
        List<Position> positions = new LinkedList<>();

        buf.readerIndex(buf.indexOf(buf.readerIndex(), buf.writerIndex(), (byte) ',') + 1);
        String imei = buf.readSlice(15).toString(StandardCharsets.US_ASCII);
        buf.skipBytes(1 + 3 + 1);

        DeviceSession deviceSession = getDeviceSession(channel, remoteAddress, imei);
        if (deviceSession == null) {
            return null;
        }

        boolean mdvr = isMdvr(deviceSession, imei);
        int ignitionBit = mdvr ? 1 : 2;

        long remainingCache = buf.readUnsignedIntLE(); // remaining cache records on device
        int count = buf.readUnsignedShortLE(); // number of data packets in this message

        for (int i = 0; i < count; i++) {
            Position position = new Position(getProtocolName());
            position.setDeviceId(deviceSession.getDeviceId());
            position.set("cacheRemaining", remainingCache);
            position.set("packetCount", count);

            Network network = new Network();

            int recordLength = buf.readUnsignedShortLE(); // length of the record after this field
            int recordStart = buf.readerIndex();
            int recordEnd = recordStart + recordLength; // the length covers the ID count and all ID sections
            int recordIndex = buf.readUnsignedShortLE(); // number of IDs in the record
            position.set(Position.KEY_INDEX, recordIndex);
            int event = 0;
            int paramCount = buf.readUnsignedByte();
            for (int j = 0; j < paramCount; j++) {
                int id = readCceId(buf);
                switch (id) {
                    case 0x01 -> {
                        event = buf.readUnsignedByte();
                        position.set(Position.KEY_EVENT, event);
                        // Set alarm based on event using decodeAlarm
                        position.addAlarm(decodeAlarm(event));
                        decodeTrailer(position, event);
                    }
                    case 0x05 -> position.setValid(buf.readUnsignedByte() > 0);
                    case 0x06 -> position.set(Position.KEY_SATELLITES, buf.readUnsignedByte());
                    case 0x07 -> position.set(Position.KEY_RSSI, buf.readUnsignedByte());
                    case 0x14 -> position.set(Position.KEY_OUTPUT, buf.readUnsignedByte());
                    case 0x15 -> {
                        int input = buf.readUnsignedByte();
                        position.set(Position.KEY_INPUT, input);
                        position.set(Position.KEY_IGNITION, BitUtil.check(input, ignitionBit));
                    }
                    case 0x47 -> {
                        int lockState = buf.readUnsignedByte();
                        if (lockState > 0) {
                            position.set(Position.KEY_LOCK, lockState == 2);
                        }
                    }
                    case 0x1B -> position.set(Position.KEY_GEOFENCE, buf.readUnsignedByte());
                    case 0x27 -> position.set("temperatureSensor", buf.readUnsignedByte());
                    case 0x93 -> position.set("clutchSwitch", buf.readUnsignedByte());
                    case 0x94 -> position.set("tachographPerformance", buf.readUnsignedByte());
                    case 0x95 -> position.set("parkingBrake", buf.readUnsignedByte());
                    case 0x96 -> position.set("cruiseControl", buf.readUnsignedByte());
                    case 0x97 -> position.set(Position.KEY_THROTTLE, buf.readUnsignedByte());
                    case 0x9E -> position.set("engineTorque", buf.readUnsignedByte());
                    case 0xA1 -> position.set(Position.KEY_ENGINE_LOAD, buf.readUnsignedByte());
                    case 0x9D -> position.set(Position.KEY_FUEL_LEVEL, buf.readUnsignedByte());
                    case 0xFE69 -> position.set(Position.KEY_BATTERY_LEVEL, buf.readUnsignedByte());
                    default -> buf.readUnsignedByte();
                }
            }

            paramCount = buf.readUnsignedByte();
            for (int j = 0; j < paramCount; j++) {
                int id = readCceId(buf);
                switch (id) {
                    case 0x08 -> position.setSpeed(UnitsConverter.knotsFromKph(buf.readUnsignedShortLE()));
                    case 0x09 -> position.setCourse(buf.readUnsignedShortLE());
                    case 0x0A -> position.set(Position.KEY_HDOP, buf.readUnsignedShortLE());
                    case 0x0B -> position.setAltitude(buf.readShortLE());
                    // raw ADC values, same as the ASCII path (fuel sensors are calibrated on raw values)
                    case 0x16 -> position.set(Position.PREFIX_ADC + 1, buf.readUnsignedShortLE());
                    case 0x17 -> position.set(Position.PREFIX_ADC + 2, buf.readUnsignedShortLE());
                    case 0x18 -> position.set(Position.PREFIX_ADC + 3, buf.readUnsignedShortLE());
                    case 0x19 -> {
                        int battery = buf.readUnsignedShortLE();
                        if (mdvr && battery <= MDVR_BATTERY_LEVEL_MAX) {
                            // XS.Smart Alpha MDVR firmware reports a small battery level (legacy battery_lv);
                            // the MDVR protocol spec (AD4) is volts * 100, which is always above this limit
                            position.set(Position.KEY_BATTERY_LEVEL, battery);
                        } else {
                            position.set(Position.KEY_BATTERY, battery * 0.01);
                        }
                    }
                    case 0x1A -> position.set(Position.KEY_POWER, buf.readUnsignedShortLE() * 0.01);
                    case 0x29 -> position.set(Position.KEY_FUEL_LEVEL, buf.readUnsignedShortLE() * 0.01);
                    case 0x40 -> {
                        event = buf.readUnsignedShortLE();
                        position.set(Position.KEY_EVENT, event);
                        position.addAlarm(decodeAlarm(event));
                        decodeTrailer(position, event);
                    }
                    case 0x91, 0x92 -> position.set(Position.KEY_OBD_SPEED, buf.readUnsignedShortLE());
                    case 0x98 -> position.set(Position.KEY_FUEL_USED, buf.readUnsignedShortLE());
                    case 0x99 -> position.set(Position.KEY_RPM, buf.readUnsignedShortLE());
                    case 0x9C -> position.set(Position.KEY_COOLANT_TEMP, buf.readUnsignedShortLE());
                    case 0x9F -> position.set(Position.PREFIX_TEMP + 1, buf.readUnsignedShortLE());
                    case 0xC9 -> position.set(Position.KEY_FUEL_CONSUMPTION, buf.readUnsignedShortLE());
                    case 0xFE25 -> { // IO status bitmask (2 bytes)
                        int value = buf.readUnsignedShortLE();
                        position.set("ioA84Raw", value);
                        String binary = String.format("%16s", Integer.toBinaryString(value)).replace(' ', '0');
                        position.set("ioA84Bits", binary); // 16-bit binary representation
                    }
                    case 0xFE26, 0xFE27, 0xFE28, 0xFE29 -> {
                        int value = buf.readUnsignedShortLE();
                        position.set("param" + Integer.toHexString(id), value);
                    }
                    case 0xFE30 -> position.set("overspeedMaxSpeed", buf.readUnsignedShortLE());
                    case 0xFE90 -> position.set(Position.KEY_GEOFENCE, buf.readUnsignedShortLE());
                    default -> buf.readUnsignedShortLE();
                }
            }

            paramCount = buf.readUnsignedByte();
            for (int j = 0; j < paramCount; j++) {
                int id = readCceId(buf);
                switch (id) {
                    case 0x02 -> position.setLatitude(buf.readIntLE() * 0.000001);
                    case 0x03 -> position.setLongitude(buf.readIntLE() * 0.000001);
                    case 0x04 -> position.setTime(new Date((946684800 + buf.readUnsignedIntLE()) * 1000)); // 2000-01-01
                    case 0x0C -> position.set(Position.KEY_ODOMETER, buf.readUnsignedIntLE());
                    case 0x0D -> position.set("runtime", buf.readUnsignedIntLE());
                    case 0x25 -> position.set(Position.KEY_DRIVER_UNIQUE_ID, String.valueOf(buf.readUnsignedIntLE()));
                    case 0x1C -> position.set("systemFlag", buf.readUnsignedIntLE());
                    case 0x98 -> position.set(Position.KEY_FUEL_USED, buf.readUnsignedIntLE());
                    case 0x9A -> position.set(Position.KEY_HOURS, buf.readUnsignedIntLE() * 360000L); // 0.1 h
                    case 0x9B -> position.set(Position.KEY_OBD_ODOMETER, buf.readUnsignedIntLE());
                    case 0xA0 -> position.set(Position.KEY_FUEL_USED, buf.readUnsignedIntLE() * 0.001);
                    case 0xA2 -> position.set(Position.KEY_FUEL_CONSUMPTION, buf.readUnsignedIntLE() * 0.01);
                    case 0xA3 -> position.set(Position.KEY_AXLE_WEIGHT, buf.readUnsignedIntLE() * 0.1);
                    case 0xA4 -> position.set("serviceDistance", buf.readUnsignedIntLE());
                    case 0xA5 -> position.set("fuelEconomy", buf.readUnsignedIntLE() * 0.001);
                    case 0xFE2F -> position.set("fatigueDrivingTime", buf.readUnsignedIntLE());
                    case 0xFEA1 -> position.set("parkingTime", buf.readUnsignedIntLE());
                    case 0xFEF4 -> position.set(Position.KEY_HOURS, buf.readUnsignedIntLE() * 60000);
                    default -> buf.readUnsignedIntLE();
                }
            }

            paramCount = buf.readUnsignedByte();
            for (int j = 0; j < paramCount; j++) {
                int id = readCceId(buf);
                int length = buf.readUnsignedByte();
                boolean alcoholValid = length >= ALCOHOL_LENGTH || event == ALCOHOL_EVENT;
                if (id == 0x6C && length < ALCOHOL_LENGTH) {
                    // MD500S Y11 firmware sends 0x01 instead of the length (0x0E) and fills the payload
                    // with stale bytes unless the record is the breath test result (event 202)
                    length = ALCOHOL_LENGTH;
                }
                int end = buf.readerIndex() + length;
                switch (id) {
                    case 0x1D, 0x1E, 0x1F, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25 -> {
                        String wifiMac = ByteBufUtil.hexDump(buf.readSlice(6)).replaceAll("(..)", "$1:");
                        network.addWifiAccessPoint(WifiAccessPoint.from(
                                wifiMac.substring(0, wifiMac.length() - 1), buf.readShortLE()));
                    }
                    case 0x0E, 0x0F, 0x10, 0x12, 0x13 -> {
                        network.addCellTower(CellTower.from(
                                buf.readUnsignedShortLE(), buf.readUnsignedShortLE(),
                                buf.readUnsignedShortLE(), buf.readUnsignedIntLE(), buf.readShortLE()));
                    }
                    case 0x2A, 0x2B, 0x2C, 0x2D, 0x2E, 0x2F, 0x30, 0x31 -> {
                        buf.readUnsignedByte(); // label
                        position.set(Position.PREFIX_TEMP + (id - 0x2A + 1), buf.readShortLE() * 0.01); // temp1..temp8
                    }
                    case 0x4B -> buf.skipBytes(length); // network information
                    case 0x39 -> { // Driver unique ID (mag card)
                        if (length > 0 && event == 37) {
                            byte[] data = new byte[length];
                            buf.readBytes(data);
                            String value = new String(data, StandardCharsets.US_ASCII)
                                    .trim()
                                    .replace(" ", "")
                                    .replace("\r", "")
                                    .replace("|", "");
                            if (!value.isEmpty()) {
                                position.set(Position.KEY_DRIVER_UNIQUE_ID, value);
                            }
                        }
                    }
                    case 0x49 -> { // Cameras status: [<ID_Len>]<Number><Status(8 bytes bitmask)>
                        if (length == 9) { // MDVR: <Number><Status(8)>
                            byte[] data = new byte[length];
                            buf.getBytes(buf.readerIndex(), data);
                            position.set("cameraStatus", reverseHex(data));
                            int supported = buf.readUnsignedByte();
                            long mask = buf.readLongLE();
                            position.set("camerasSupported", supported);
                            position.set("camerasMask", mask);
                            long limitMask = supported >= 64 ? -1L : (1L << supported) - 1;
                            position.set("camerasConnected", Long.bitCount(mask & limitMask));
                        } else if (length >= 10) {
                            int idLen = buf.readUnsignedByte();
                            int supported = buf.readUnsignedByte();
                            long mask = buf.readLongLE(); // little-endian bit order
                            position.set("cameraIdLength", idLen);
                            position.set("camerasSupported", supported);
                            position.set("camerasMask", mask);
                            long limitMask = supported >= 64 ? -1L : (1L << supported) - 1;
                            int connected = Long.bitCount(mask & limitMask);
                            position.set("camerasConnected", connected);
                            if (length > 10) {
                                buf.skipBytes(length - 10); // skip any trailing bytes
                            }
                        } else {
                            buf.skipBytes(length); // invalid length
                        }
                    }
                    case 0xFE31 -> {
                        int alarmProtocol = buf.readUnsignedByte();
                        position.set("alarmType", buf.readUnsignedByte());
                        if (alarmProtocol == 0x02 && length > 3) {
                            String file = buf.readCharSequence(length - 2, StandardCharsets.US_ASCII).toString();
                            String folder = file.substring(0, 8).replaceAll("(\\d{4})(\\d{2})(\\d{2})", "$1-$2-$3");
                            position.set(Position.KEY_IMAGE, folder + "/" + file);
                        } else {
                            buf.skipBytes(length - 2);
                        }
                    }
                    case 0xFE73 -> {
                        buf.readUnsignedByte(); // version
                        position.set(
                                "tagName",
                                buf.readCharSequence(buf.readUnsignedByte(), StandardCharsets.US_ASCII).toString());
                        buf.skipBytes(6); // mac
                        position.set("tagBattery", buf.readUnsignedByte());
                        position.set("tagTemp", buf.readShortLE() / 256.0);
                        position.set("tagHumidity", buf.readShortLE() / 256.0);
                        buf.readUnsignedShortLE(); // high temperature threshold
                        buf.readUnsignedShortLE(); // low temperature threshold
                        buf.readUnsignedShortLE(); // high humidity threshold
                        buf.readUnsignedShortLE(); // low humidity threshold
                    }
                    case 0xFEA8 -> {
                        for (int k = 1; k <= 3; k++) {
                            if (buf.readUnsignedByte() > 0) {
                                String key = k == 1 ? Position.KEY_BATTERY_LEVEL : "battery" + k + "Level";
                                position.set(key, buf.readUnsignedByte());
                            } else {
                                buf.readUnsignedByte();
                            }
                        }
                        buf.readUnsignedByte(); // battery alert
                    }
                    case 0xFE2B -> { // magnetic sensor extended: <Status><Forward count><Reverse count><RPM>
                        if (length >= 11) {
                            int status = buf.readUnsignedByte();
                            long forward = buf.readUnsignedIntLE();
                            long reverse = buf.readUnsignedIntLE();
                            int rpm = buf.readUnsignedShortLE();
                            // Reuse naming consistent with ASCII magnetic block
                            position.set("mgState", status);
                            position.set("mgForward", forward);
                            position.set("mgBackward", reverse);
                            position.set("mgRpm", rpm);
                            if (length > 11) {
                                buf.skipBytes(length - 11); // skip any extra bytes if present
                            }
                        } else {
                            buf.skipBytes(length); // insufficient length; skip
                        }
                    }
                    case 0xFEED -> { // magnetic sensor extended v2
                        if (length >= 17) {
                            int version = buf.readUnsignedByte();
                            int state = buf.readUnsignedByte(); // 00 stop, 01 forward, 02 backward
                            long forward = buf.readUnsignedIntLE();
                            long reverse = buf.readUnsignedIntLE();
                            int rawRpm = buf.readUnsignedShortLE();
                            int rawInterval = buf.readUnsignedShortLE();
                            int last60 = buf.readUnsignedByte();
                            int last30 = buf.readUnsignedByte();
                            int last5 = buf.readUnsignedByte();
                            position.set("mgVersion", version);
                            position.set("mgState", state);
                            position.set("mgForward", forward);
                            position.set("mgBackward", reverse);
                            double mgRpm = rawRpm * 0.01;
                            double mgInterval = rawInterval * 0.01;
                            // round to 2 decimal places explicitly
                            mgRpm = Math.round(mgRpm * 100.0) / 100.0;
                            mgInterval = Math.round(mgInterval * 100.0) / 100.0;
                            position.set("mgRpm", mgRpm); // ทศนิยมสองตำแหน่ง
                            position.set("mgInterval", mgInterval); // ทศนิยมสองตำแหน่ง
                            position.set("mgCount60", last60);
                            position.set("mgCount30", last30);
                            position.set("mgCount5", last5);
                            if (length > 17) {
                                buf.skipBytes(length - 17); // skip any trailing bytes
                            }
                        } else {
                            byte[] data = new byte[length];
                            buf.readBytes(data);
                            position.set("paramfeed", ByteBufUtil.hexDump(data));
                        }
                    }
                    case 0x6A -> decodeTripSummary(position, buf, length);
                    case 0x6C -> {
                        if (alcoholValid) {
                            decodeAlcohol(position, buf, length);
                        }
                    }
                    case 0xF82E -> decodeOverspeedStatistics(position, buf, length);
                    case 0xFE2A -> { // A84 supplementary info: <minor event><activation time, s>
                        if (length >= 5) {
                            position.set("a84Event", buf.readUnsignedByte());
                            position.set("a84Duration", buf.readUnsignedIntLE());
                        }
                    }
                    case 0xFE6A -> { // face recognition: <protocol><type><photo name>
                        if (length >= 2) {
                            buf.readUnsignedByte(); // alarm protocol
                            position.set("faceAlarmType", buf.readUnsignedByte());
                            String photo = readCceString(buf, length - 2);
                            if (!photo.isEmpty()) {
                                position.set("facePhoto", photo);
                            }
                        }
                    }
                    case 0xFE79 -> decodeAlarmVideos(position, buf, length, "alarmVideoCh");
                    case 0xFE80 -> decodeAlarmVideos(position, buf, length, "alarmVideoBCh");
                    default -> buf.skipBytes(length);
                }
                buf.readerIndex(end); // always continue at the next ID, whatever the case consumed
            }

            // always continue at the next record, even if an ID was shorter or longer than declared
            if (recordLength > 2 && recordEnd <= buf.writerIndex()) {
                buf.readerIndex(recordEnd);
            }

            if (mdvr) { // custom events have other meanings on other models
                if (event == ALCOHOL_START_EVENT) {
                    position.set(AlcoholEventHandler.KEY_ALCOHOL_TEST, AlcoholEventHandler.TEST_STARTED);
                } else if (event == ALCOHOL_EVENT && position.hasAttribute("alcoholState")) {
                    position.set(AlcoholEventHandler.KEY_ALCOHOL_TEST, AlcoholEventHandler.TEST_RESULT);
                }
            }

            if (position.getFixTime() == null) {
                getLastLocation(position, null); // a record without time must not reach the handlers
            }

            if (network.getCellTowers() != null || network.getWifiAccessPoints() != null) {
                position.setNetwork(network);
            }
            positions.add(position);
        }

        return positions;
    }

    private static final long CCE_EPOCH = 946684800; // 2000-01-01 00:00:00 UTC
    private static final int ALCOHOL_LENGTH = 14; // CCE ID 0x6C payload after the length byte
    private static final int ALCOHOL_START_EVENT = 201; // custom event 1: breath test started
    private static final int ALCOHOL_EVENT = 202; // custom event 2: breath test result

    // CCE parameter IDs are one byte, or two bytes when prefixed with 0xFE or 0xF8 (e.g. 0xFE31, 0xF82E)
    private static int readCceId(ByteBuf buf) {
        int prefix = buf.getUnsignedByte(buf.readerIndex());
        return prefix == 0xFE || prefix == 0xF8 ? buf.readUnsignedShort() : buf.readUnsignedByte();
    }

    private static long readCceTime(ByteBuf buf) {
        return (CCE_EPOCH + buf.readUnsignedIntLE()) * 1000;
    }

    private static String readCceString(ByteBuf buf, int length) {
        String value = buf.readCharSequence(length, StandardCharsets.US_ASCII).toString();
        int end = value.indexOf('\0');
        return (end >= 0 ? value.substring(0, end) : value).trim();
    }

    // CCE ID 0x6C (MD500S alcohol sensor):
    // <version 1><start time 4><end time 4><concentration 2><alarm threshold 2><breath state 1>
    private static void decodeAlcohol(Position position, ByteBuf buf, int length) {
        if (length < ALCOHOL_LENGTH) {
            return;
        }
        position.set("alcoholVersion", buf.readUnsignedByte());
        position.set("alcoholStartTime", readCceTime(buf));
        position.set("alcoholEndTime", readCceTime(buf));
        int concentration = buf.readUnsignedShortLE();
        int threshold = buf.readUnsignedShortLE();
        position.set("alcoholConcentration", concentration);
        position.set("alcoholThreshold", threshold);
        int state = buf.readUnsignedByte(); // 0 no detection, 1 passed, 2 failed to blow, 3 excessive alcohol
        position.set("alcoholState", state);
        if (state == 1 || state == 3) {
            // same attributes as Howen event 61: the alarm means a completed breath test, not an exceeded limit;
            // states 0 and 2 have no measurement and must not look like a passed test
            position.set("alcohol", "{\"cur\":\"" + concentration + ".000000\",\"unit\":\"0\",\"vt\":\""
                    + threshold + ".000000\"}");
            position.set("alcoholLevel", (double) concentration);
            position.set("alcoholDetected", true);
            position.addAlarm(Position.ALARM_ALCOHOL);
        }
    }

    // CCE ID 0xF82E: overspeed statistics (times since 2000, coordinates in millionths of a degree)
    private static void decodeOverspeedStatistics(Position position, ByteBuf buf, int length) {
        if (length < 32) {
            return;
        }
        position.set("overspeedStartTime", readCceTime(buf));
        position.set("overspeedStartLongitude", buf.readIntLE() * 0.000001);
        position.set("overspeedStartLatitude", buf.readIntLE() * 0.000001);
        position.set("overspeedEndTime", readCceTime(buf));
        position.set("overspeedEndLongitude", buf.readIntLE() * 0.000001);
        position.set("overspeedEndLatitude", buf.readIntLE() * 0.000001);
        position.set("overspeedDuration", buf.readUnsignedIntLE());
        position.set("overspeedAverageSpeed", buf.readUnsignedShortLE() * 0.1);
        position.set("overspeedMaxSpeed", buf.readUnsignedShortLE() * 0.1);
    }

    // CCE ID 0x6A: trip summary sent with the engine shutdown event (version 1)
    private static void decodeTripSummary(Position position, ByteBuf buf, int length) {
        if (length < 15 || buf.readUnsignedByte() != 1) {
            return;
        }
        position.set("tripDistance", buf.readUnsignedIntLE());
        position.set("tripDuration", buf.readUnsignedIntLE());
        position.set("tripAverageSpeed", buf.readUnsignedShortLE());
        position.set("tripMaxSpeed", buf.readUnsignedShortLE());
        position.set("tripFuelConsumption", buf.readUnsignedShortLE() * 0.01);
    }

    // CCE IDs 0xFE79 / 0xFE80: alarm video names, <version>{<channel><type><name length><name>}
    private static void decodeAlarmVideos(Position position, ByteBuf buf, int length, String prefix) {
        if (length < 1) {
            return;
        }
        int end = buf.readerIndex() + length;
        buf.readUnsignedByte(); // version
        while (buf.readerIndex() + 3 <= end) {
            int channel = buf.readUnsignedByte();
            int type = buf.readUnsignedByte(); // 1 ADAS, 2 DMS, 3 ordinary camera
            int nameLength = Math.min(buf.readUnsignedByte(), end - buf.readerIndex());
            String name = readCceString(buf, nameLength);
            if (!name.isEmpty()) {
                position.set(prefix + channel, name);
                position.set(prefix + channel + "Type", type);
            }
        }
    }

    // hex of the bytes in reverse order, as the legacy gateway reported camera status (CRS)
    private static String reverseHex(byte[] data) {
        StringBuilder result = new StringBuilder(data.length * 2);
        for (int i = data.length - 1; i >= 0; i--) {
            result.append(String.format("%02X", data[i] & 0xFF));
        }
        return result.toString();
    }

    private void requestPhotoPacket(Channel channel, SocketAddress remoteAddress, String imei, String file, int index) {
        if (channel != null) {
            String content = "D00," + file + "," + index;
            int length = 1 + imei.length() + 1 + content.length() + 5;
            String response = String.format("@@O%02d,%s,%s*", length, imei, content);
            response += Checksum.sum(response) + "\r\n";
            channel.writeAndFlush(new NetworkMessage(response, remoteAddress));
        }
    }

    private void requestHeartbeat(Channel channel, SocketAddress socketAddress, String imei, int watchdog) {
        if (watchdog > 0 && watchdog < 6) {
            if (channel != null) {
                char dataId = MeitrackProtocolEncoder.randomASCII();
                String content = "B25,60";
                int length = 1 + imei.length() + 1 + content.length() + 5;
                String response = String.format("@@%c%02d,%s,%s*", dataId, length, imei, content);
                response += Checksum.sum(response) + "\r\n";
                LOGGER.info("Meitrack Command:" + response);
                channel.writeAndFlush(new NetworkMessage(response, socketAddress));
            }
        }
    }

    private Position decodeCommandSend(Channel channel, SocketAddress remoteAddress,
            ByteBuf buf, int index, String imei) {
            Position position = new Position(getProtocolName());
            position.setDeviceId(getDeviceSession(channel, remoteAddress, imei).getDeviceId());
            getLastLocation(position, null);
            String command = buf.toString(index + 1, buf.writerIndex() - index - 8, StandardCharsets.US_ASCII);
            position.set(Position.KEY_COMMAND, command);
            return position;
    }

    private Position decodeCommandResult(Channel channel, SocketAddress remoteAddress,
            ByteBuf buf, int index, String imei) {
            Position position = new Position(getProtocolName());
            position.setDeviceId(getDeviceSession(channel, remoteAddress, imei).getDeviceId());
            getLastLocation(position, null);
            String result = buf.toString(index + 1, buf.writerIndex() - index - 8, StandardCharsets.US_ASCII);
            position.set(Position.KEY_RESULT, result);
            return position;
    }

    private static final int TEMPERATURE_SENSOR_ENTRY = 9; // SN (8 bytes) + number (1 byte)
    private static final int TEMPERATURE_SENSOR_MAX = 8;

    private int binaryPayloadEnd(ByteBuf buf) {
        int end = buf.writerIndex();
        if (end >= 2 && buf.getByte(end - 2) == '\r' && buf.getByte(end - 1) == '\n') {
            end -= 2;
        }
        return end - 3; // "*XX" checksum
    }

    private Position decodeCommandResultC42(Channel channel, SocketAddress remoteAddress,
            ByteBuf buf, int index, String imei) {
        Position position = new Position(getProtocolName());
        position.setDeviceId(getDeviceSession(channel, remoteAddress, imei).getDeviceId());
        getLastLocation(position, null);

        // SN and number are binary, entries are separated by ','
        int start = index + 5;
        int count = (binaryPayloadEnd(buf) - start + 1) / (TEMPERATURE_SENSOR_ENTRY + 1);
        if (count <= 0) {
            return null;
        }

        List<ByteBuf> sensors = new LinkedList<>();
        boolean[] used = new boolean[256];
        StringBuilder result = new StringBuilder();
        StringBuilder sn = new StringBuilder();
        for (int i = 0; i < count; i++) {
            ByteBuf sensor = buf.slice(start + i * (TEMPERATURE_SENSOR_ENTRY + 1), TEMPERATURE_SENSOR_ENTRY);
            sensors.add(sensor);
            used[sensor.getUnsignedByte(8)] = true;
            if (i > 0) {
                result.append(",");
                sn.append(",");
            }
            result.append("Temp").append(i + 1).append(":").append(ByteBufUtil.hexDump(sensor));
            sn.append(ByteBufUtil.hexDump(sensor, 0, 8));
        }
        LOGGER.info("MSG C42: " + imei + "," + result);

        SensorSnState state = sensorSnStates.computeIfAbsent(position.getDeviceId(), k -> new SensorSnState());
        state.sn = sn.toString();
        state.pending = null;
        position.set(KEY_TEMP_SN, sn.toString());

        List<ByteBuf> unregistered = new LinkedList<>();
        int number = 1;
        for (ByteBuf sensor : sensors) {
            if (sensor.getUnsignedByte(8) == 0) {
                while (used[number]) {
                    number += 1;
                }
                ByteBuf entry = Unpooled.copiedBuffer(sensor);
                entry.setByte(8, number);
                used[number] = true;
                unregistered.add(entry);
            }
        }
        registerTemperatureSensors(channel, remoteAddress, imei, unregistered);

        position.set(Position.KEY_RESULT, result.toString());
        return position;
    }

    private void registerTemperatureSensors(
            Channel channel, SocketAddress remoteAddress, String imei, List<ByteBuf> sensors) {
        if (channel == null || sensors.isEmpty()) {
            sensors.forEach(ByteBuf::release);
            return;
        }
        ByteBuf content = Unpooled.buffer();
        content.writeCharSequence("C40", StandardCharsets.US_ASCII);
        for (ByteBuf sensor : sensors) {
            content.writeByte(',');
            content.writeBytes(sensor);
            sensor.release();
        }

        // binary SN must not go through String conversion, bytes >= 0x80 would be replaced
        int length = 1 + imei.length() + 1 + content.readableBytes() + 5;
        ByteBuf response = Unpooled.buffer();
        response.writeCharSequence(String.format("@@%c%02d,%s,",
                MeitrackProtocolEncoder.randomASCII(), length, imei), StandardCharsets.US_ASCII);
        response.writeBytes(content);
        content.release();
        response.writeByte('*');
        int checksum = 0;
        for (int i = response.readerIndex(); i < response.writerIndex(); i++) {
            checksum += response.getUnsignedByte(i);
        }
        response.writeCharSequence(String.format("%02X\r\n", checksum & 0xFF), StandardCharsets.US_ASCII);
        LOGGER.info("Meitrack Command: " + ByteBufUtil.hexDump(response));
        channel.writeAndFlush(new NetworkMessage(response, remoteAddress));
    }

    private Position decodeCommandResultC40(Channel channel, SocketAddress remoteAddress,
            ByteBuf buf, int index, String imei) {
        Position position = new Position(getProtocolName());
        position.setDeviceId(getDeviceSession(channel, remoteAddress, imei).getDeviceId());
        getLastLocation(position, null);

        // SN (8 bytes) + number (1 byte) + result (1 byte: 1 ok, 2 exists, 3 all registered, 4 failed)
        int start = index + 5;
        int count = (binaryPayloadEnd(buf) - start + 1) / (TEMPERATURE_SENSOR_ENTRY + 2);
        StringBuilder result = new StringBuilder();
        List<ByteBuf> retry = new LinkedList<>();
        for (int i = 0; i < count; i++) {
            int offset = start + i * (TEMPERATURE_SENSOR_ENTRY + 2);
            int number = buf.getUnsignedByte(offset + 8);
            int code = buf.getUnsignedByte(offset + 9);
            if (i > 0) {
                result.append(",");
            }
            result.append("Temp").append(number).append(":")
                    .append(ByteBufUtil.hexDump(buf, offset, 8)).append(":").append(code);
            // number may still be held by a sensor that is registered but not connected, try next one
            if (code == 2 && number < TEMPERATURE_SENSOR_MAX) {
                ByteBuf entry = Unpooled.copiedBuffer(buf.slice(offset, TEMPERATURE_SENSOR_ENTRY));
                entry.setByte(8, number + 1);
                retry.add(entry);
            }
        }
        LOGGER.info("MSG C40: " + imei + "," + result);
        registerTemperatureSensors(channel, remoteAddress, imei, retry);
        position.set(Position.KEY_RESULT, result.toString());
        return position;
    }

    @Override
    protected Object decode(
            Channel channel, SocketAddress remoteAddress, Object msg) throws Exception {

        ByteBuf buf = (ByteBuf) msg;

        int index = buf.indexOf(buf.readerIndex(), buf.writerIndex(), (byte) ',');
        String imei = buf.toString(index + 1, 15, StandardCharsets.US_ASCII);
        String command = buf.toString(0, 2, StandardCharsets.US_ASCII);
        index = buf.indexOf(index + 1, buf.writerIndex(), (byte) ',');
        String type = buf.toString(index + 1, 3, StandardCharsets.US_ASCII);

        return switch (type) {
            case "AAC" -> {
                if (channel != null) {
                    String response = String.format("@@z27,%s,AAC,1*", imei);
                    response += Checksum.sum(response) + "\r\n";
                    channel.writeAndFlush(new NetworkMessage(response, remoteAddress));
                }
                yield null;
            }
            case "D00" -> {
                if (photo == null) {
                    photo = Unpooled.buffer();
                }

                index = index + 1 + type.length() + 1;
                int endIndex = buf.indexOf(index, buf.writerIndex(), (byte) ',');
                String file = buf.toString(index, endIndex - index, StandardCharsets.US_ASCII);
                index = endIndex + 1;
                endIndex = buf.indexOf(index, buf.writerIndex(), (byte) ',');
                int total = Integer.parseInt(buf.toString(index, endIndex - index, StandardCharsets.US_ASCII));
                index = endIndex + 1;
                endIndex = buf.indexOf(index, buf.writerIndex(), (byte) ',');
                int current = Integer.parseInt(buf.toString(index, endIndex - index, StandardCharsets.US_ASCII));

                buf.readerIndex(endIndex + 1);
                photo.writeBytes(buf.readSlice(buf.readableBytes() - 1 - 2 - 2));

                if (current == total - 1) {
                    Position position = new Position(getProtocolName());
                    position.setDeviceId(getDeviceSession(channel, remoteAddress, imei).getDeviceId());

                    getLastLocation(position, null);

                    position.set(Position.KEY_IMAGE, writeMediaFile(imei, photo, "jpg"));
                    photo.release();
                    photo = null;

                    yield position;
                } else {
                    if ((current + 1) % 8 == 0) {
                        requestPhotoPacket(channel, remoteAddress, imei, file, current + 1);
                    }
                    yield null;
                }
            }
            case "D03" -> {
                photo = Unpooled.buffer();
                requestPhotoPacket(channel, remoteAddress, imei, "camera_picture.jpg", 0);
                yield null;
            }
            case "D82" -> {
                Position position = new Position(getProtocolName());
                position.setDeviceId(getDeviceSession(channel, remoteAddress, imei).getDeviceId());
                getLastLocation(position, null);
                String result = buf.toString(index + 1, buf.writerIndex() - index - 4, StandardCharsets.US_ASCII);
                position.set(Position.KEY_RESULT, result);
                yield position;
            }
            case "CCC" -> decodeBinaryC(channel, remoteAddress, buf);
            case "CCE" -> decodeBinaryE(channel, remoteAddress, buf);
            case "B25" -> {
                int watchdog = -1;
                try {
                    String value = buf.toString(index + 5, 1, StandardCharsets.US_ASCII);
                    LOGGER.info("imei: " + imei + " B25: " + value);
                    watchdog = Integer.valueOf(value);
                } catch (Exception e) {
                    watchdog = -1;
                }
                requestHeartbeat(channel, remoteAddress, imei, watchdog);
                yield null;
            }
            case "B47" -> {
                yield decodeCommandSend(channel, remoteAddress, buf, index, imei);
            }
            case  "B67" -> {
                yield decodeCommandResult(channel, remoteAddress, buf, index, imei);
            }
            case "AAA" -> {
                yield decodeRegular(channel, remoteAddress, buf);
            }
            case "C40" -> command.equals("$$")
                    ? decodeCommandResultC40(channel, remoteAddress, buf, index, imei)
                    : decodeCommandSend(channel, remoteAddress, buf, index, imei);
            case "C42" -> {
                LOGGER.info("MSG Data: " + buf.toString(StandardCharsets.US_ASCII));
                if (command.equals("$$")) {
                    if (type.equals("C42")) {
                        yield decodeCommandResultC42(channel, remoteAddress, buf, index, imei);
                    } else {
                        yield decodeCommandResult(channel, remoteAddress, buf, index, imei);
                    }
                } else {
                    yield decodeCommandSend(channel, remoteAddress, buf, index, imei);
                }
            }
            default -> decodeRegular(channel, remoteAddress, buf);
        };
    }

}
