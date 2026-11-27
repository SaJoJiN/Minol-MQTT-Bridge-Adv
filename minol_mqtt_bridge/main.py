import time
import json
import os
import csv
import logging
import sys
from datetime import datetime
import paho.mqtt.client as mqtt
from minol_connector import MinolConnector

OPTIONS_PATH = '/data/options.json'


def load_config():
    """Load configuration from Home Assistant options.json or environment variables."""
    if os.path.exists(OPTIONS_PATH):
        with open(OPTIONS_PATH, 'r') as f:
            return json.load(f)
    else:
        return {
            "minol_email": os.environ.get("MINOL_EMAIL"),
            "minol_password": os.environ.get("MINOL_PASSWORD"),
            "mqtt_host": os.environ.get("MQTT_HOST", "localhost"),
            "mqtt_port": int(os.environ.get("MQTT_PORT", 1883)),
            "mqtt_user": os.environ.get("MQTT_USER"),
            "mqtt_password": os.environ.get("MQTT_PASSWORD"),
            "scan_interval_hours": 6,
            "base_url": os.environ.get("BASE_URL"),
            "log_level": os.environ.get("LOG_LEVEL", "INFO")
        }


config = load_config()

log_level_str = config.get("log_level", "INFO").upper()
log_level = getattr(logging, log_level_str, logging.INFO)
logging.basicConfig(
    level=log_level,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    stream=sys.stdout,
    force=True
)
logger = logging.getLogger("MinolBridge")
logger.info(f"Log level set to: {log_level_str}")

if config.get("base_url") is None:
    logger.error("No base_url configured, aborting")
    sys.exit(1)

mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)

if config.get("mqtt_user") and config.get("mqtt_password"):
    mqtt_client.username_pw_set(config["mqtt_user"], config["mqtt_password"])


def connect_mqtt():
    """Connect to the MQTT broker."""
    try:
        mqtt_client.connect(config["mqtt_host"], config["mqtt_port"], 60)
        mqtt_client.loop_start()
        logger.info("Connected to MQTT Broker")
    except Exception as e:
        logger.error(f"Failed to connect to MQTT: {e}")
        sys.exit(1)


def publish_discovery_config(sensor_type, unique_id, name, unit, icon, device_class, state_class="total_increasing", attributes_topic=None):
    """Publish Home Assistant MQTT discovery configuration for automatic sensor creation."""
    topic = f"homeassistant/sensor/minol/{unique_id}/config"

    payload = {
        "name": name,
        "unique_id": f"minol_{unique_id}",
        "state_topic": f"minol/{unique_id}/state",
        "icon": icon,
        "platform": "mqtt",
        "device": {
            "identifiers": ["minol_account"],
            "name": "Minol Customer Portal",
            "manufacturer": "Minol",
            "model": "Web Scraper"
        }
    }

    if unit:
        payload["unit_of_measurement"] = unit
    if device_class:
        payload["device_class"] = device_class
    if state_class:
        payload["state_class"] = state_class
    if attributes_topic:
        payload["json_attributes_topic"] = attributes_topic

    mqtt_client.publish(topic, json.dumps(payload), qos=0, retain=True)


def publish_state(unique_id, value):
    """Publish sensor state value to MQTT."""
    topic = f"minol/{unique_id}/state"
    mqtt_client.publish(topic, str(value), qos=0, retain=True)


def publish_attributes(unique_id, attributes):
    """Publish sensor JSON attributes to MQTT."""
    topic = f"minol/{unique_id}/attributes"
    mqtt_client.publish(topic, json.dumps(attributes), qos=0, retain=True)


def export_history_csv(data):
    """Export monthly timeline data to CSV for Home Assistant import_statistics."""
    csv_paths = ["/config/minol_history_import.csv", "/data/minol_history_import.csv"]
    target_path = next((p for p in csv_paths if os.path.isdir(os.path.dirname(p))), None)
    if not target_path:
        return

    mapping = {
        "heating": ("sensor.minol_heating_total", "kWh"),
        "hot_water": ("sensor.minol_hot_water_total", "m³"),
        "cold_water": ("sensor.minol_cold_water_total", "m³"),
    }

    rows = []
    for cat_key, (stat_id, unit) in mapping.items():
        if cat_key not in data or "timeline" not in data[cat_key]:
            continue
        timeline = [e for e in data[cat_key]["timeline"] if e.get("label") != "REF" and e.get("period_int")]
        timeline.sort(key=lambda x: str(x.get("period_int")))

        running_sum = 0.0
        for entry in timeline:
            p_int = str(entry.get("period_int"))
            if len(p_int) == 6:
                val = float(entry.get("value", 0) or 0)
                running_sum = round(running_sum + val, 3)
                date_str = f"28.{p_int[4:6]}.{p_int[:4]} 23:00"
                rows.append([stat_id, unit, date_str, running_sum, running_sum])

    if rows:
        try:
            with open(target_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f, delimiter=";")
                writer.writerow(["statistic_id", "unit", "start", "state", "sum"])
                writer.writerows(rows)
            logger.info(f"Exported {len(rows)} historical entries to {target_path}")
        except Exception as e:
            logger.warning(f"Could not write CSV export: {e}")

def run_sync():
    """Main sync cycle: authenticate, fetch data, and publish true meter readings to MQTT."""
    connector = MinolConnector(config["minol_email"], config["minol_password"], config["base_url"])

    logger.info("Starting authentication...")
    if not connector.authenticate():
        logger.error("Authentication failed. Retrying next cycle.")
        return

    logger.info("Fetching consumption data...")
    data = connector.get_consumption_data(months_back=24, force_update=True)

    if not data:
        logger.error("No data received.")
        return

    export_history_csv(data)

    user_info = connector.user_info
    if user_info:
        address_parts = [
            user_info.get("addrStreet", ""),
            user_info.get("addrHouseNum", ""),
            user_info.get("addrPostalCode", ""),
            user_info.get("addrCity", "")
        ]
        full_address = " ".join([p for p in address_parts if p]).strip()

        customer_attrs = {
            "email": user_info.get("email", ""),
            "customer_number": user_info.get("userNumber", ""),
            "tenant_number": user_info.get("nenr", "").strip(),
            "property_number": user_info.get("lgnr", "").strip(),
            "floor": user_info.get("geschossText", ""),
            "position": user_info.get("lageText", ""),
            "address": full_address,
            "name": user_info.get("name", ""),
            "move_in_date": user_info.get("einzugMieter", ""),
        }

        publish_discovery_config(
            "info", "customer_info", "Minol Customer Info", "", "mdi:account", None,
            state_class=None, attributes_topic="minol/customer_info/attributes"
        )
        publish_state("customer_info", customer_attrs.get("customer_number", "N/A"))
        publish_attributes("customer_info", customer_attrs)

    def calculate_din_comparison(timeline):
        if not timeline:
            return None
        try:
            total_actual = sum(float(e.get("value", 0) or 0) for e in timeline if e and e.get("label") != "REF")
            total_ref = sum(float(e.get("value", 0) or 0) for e in timeline if e and e.get("label") == "REF")
            if total_ref > 0:
                return round(((total_actual - total_ref) / total_ref) * 100, 1)
        except (TypeError, ValueError) as e:
            logger.warning(f"Error calculating DIN comparison: {e}")
        return None

    def publish_category_total(category_key, uid, name, default_unit, icon, default_device_class):
        if category_key not in data or "error" in data[category_key]:
            return

        rooms = data[category_key].get("by_room", [])
        timeline = data[category_key].get("timeline", [])
        din_comparison = calculate_din_comparison(timeline)

        total_reading = round(sum(float(r.get("reading", 0) or 0) for r in rooms), 3)
        period_consumption = round(float(data[category_key].get("total_consumption", 0) or 0), 3)

        raw_units = {str(r.get("unit", "")).upper() for r in rooms if r.get("unit")}
        unit = default_unit
        device_class = default_device_class
        if category_key == "heating" and raw_units and "KWH" not in raw_units:
            unit = "EH"
            device_class = None

        state_val = total_reading if total_reading > 0 else period_consumption

        timeline_attrs = {
            "total_meter_reading": total_reading,
            "period_consumption": period_consumption,
            "monthly_data": [
                {
                    "period": entry.get("period"),
                    "period_int": entry.get("period_int"),
                    "value": entry.get("value", 0),
                    "label": entry.get("label", "")
                }
                for entry in timeline
            ],
            "din_comparison_percent": din_comparison,
            "last_update": data.get("timestamp", ""),
        }

        publish_discovery_config(
            category_key, uid, name, unit, icon, device_class,
            state_class="total_increasing", attributes_topic=f"minol/{uid}/attributes"
        )
        publish_state(uid, state_val)
        publish_attributes(uid, timeline_attrs)

    publish_category_total("heating", "heating_total", "Minol Heating Total", "kWh", "mdi:radiator", "energy")
    publish_category_total("hot_water", "hot_water_total", "Minol Hot Water Total", "m³", "mdi:water-thermometer", "water")
    publish_category_total("cold_water", "cold_water_total", "Minol Cold Water Total", "m³", "mdi:water-pump", "water")

    def process_rooms_extended(category_key, category_name, default_unit, icon, default_device_class):
        if category_key not in data or "by_room" not in data[category_key]:
            return

        overall_timeline = data[category_key].get("timeline", [])

        for room in data[category_key]["by_room"]:
            r_name = room.get("room_name", "Unknown")
            device_num = room.get("device_number", "")

            safe_room = "".join(c for c in r_name if c.isalnum()).lower() \
                .replace("ä", "ae").replace("ö", "oe").replace("ü", "ue").replace("ß", "ss")
            safe_device = "".join(c for c in str(device_num) if c.isalnum())
            uid = f"{category_key}_{safe_room}_{safe_device}" if safe_device else f"{category_key}_{safe_room}"

            reading_val = float(room.get("reading", 0) or 0)
            consumption_val = float(room.get("consumption", 0) or 0)
            val = reading_val if reading_val > 0 else consumption_val

            raw_unit = str(room.get("unit", "")).upper()
            unit = default_unit
            device_class = default_device_class
            if category_key == "heating" and raw_unit and raw_unit != "KWH":
                unit = raw_unit
                device_class = None

            device_suffix = f" ({device_num})" if device_num else ""
            sensor_name = f"Minol {r_name} {category_name}{device_suffix}"

            extended_attrs = {
                "room_name": r_name,
                "device_number": device_num,
                "current_reading": reading_val,
                "initial_reading": room.get("initial_reading", 0),
                "period_consumption": consumption_val,
                "evaluation_factor": room.get("evaluation_score", 0),
                "unit_raw": raw_unit,
                "consumption_evaluated": room.get("consumption_evaluated", 0),
                "monthly_history": {
                    "overall_timeline": [
                        {"period": e.get("period"), "value": e.get("value", 0)}
                        for e in overall_timeline
                    ]
                }
            }

            publish_discovery_config(
                category_key, uid, sensor_name, unit, icon, device_class,
                state_class="total_increasing", attributes_topic=f"minol/{uid}/attributes"
            )
            publish_state(uid, val)
            publish_attributes(uid, extended_attrs)

    process_rooms_extended("heating", "Heating", "kWh", "mdi:radiator", "energy")
    process_rooms_extended("hot_water", "Hot Water", "m³", "mdi:water-thermometer", "water")
    process_rooms_extended("cold_water", "Cold Water", "m³", "mdi:water-pump", "water")

    def publish_din_comparison(category_key, category_name):
        if category_key not in data or "timeline" not in data[category_key]:
            return
        din_comparison = calculate_din_comparison(data[category_key]["timeline"])
        if din_comparison is not None:
            uid = f"{category_key}_din_comparison"
            publish_discovery_config(
                category_key, uid, f"Minol {category_name} DIN Comparison", "%", "mdi:chart-line", None,
                state_class="measurement", attributes_topic=f"minol/{uid}/attributes"
            )
            publish_state(uid, din_comparison)
            publish_attributes(uid, {
                "interpretation": "above average" if din_comparison > 0 else "below average",
                "din_comparison_percent": din_comparison,
            })

    publish_din_comparison("heating", "Heating")
    publish_din_comparison("hot_water", "Hot Water")
    publish_din_comparison("cold_water", "Cold Water")

    logger.info("Data published to MQTT successfully with true meter readings!")


if __name__ == "__main__":
    connect_mqtt()

    while True:
        try:
            run_sync()
        except Exception as e:
            logger.error(f"Critical error in main loop: {e}")

        interval = config.get("scan_interval_hours", 12)
        logger.info(f"Sleeping for {interval} hours...")
        time.sleep(interval * 3600)
