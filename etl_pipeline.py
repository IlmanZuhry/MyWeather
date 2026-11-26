import os
import time
import json
import requests
import psycopg2
import schedule
from datetime import datetime, timezone, timedelta
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

SUPABASE_URI = os.getenv("SUPABASE_URI")
MONGO_URI = os.getenv("MONGO_URI")

WIB = timezone(timedelta(hours=7))

mongo_client = MongoClient(
    MONGO_URI,
    serverSelectionTimeoutMS=20000,
    connectTimeoutMS=20000,
)
mongo_db = mongo_client["hybrid_environment_db"]
readings_collection = mongo_db["weather_air_readings"]


def get_pg_connection():
    return psycopg2.connect(SUPABASE_URI)


def fetch_bmkg_weather(adm4_code):
    """Mengambil data prakiraan cuaca terkini dari API Publik BMKG dengan auto-fallback"""
    parts = adm4_code.split(".")
    candidates = [adm4_code]
    if len(parts) == 4:
        base_kec = f"{parts[0]}.{parts[1]}.{parts[2]}"
        for suffix in ["1001", "1002", "1003", "2001", "2002"]:
            alt = f"{base_kec}.{suffix}"
            if alt not in candidates:
                candidates.append(alt)

    headers = {"User-Agent": "MyWeatherMonitor/2.0"}
    for code in candidates:
        url = f"https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4={code}"
        try:
            resp = requests.get(url, headers=headers, timeout=8)
            if resp.status_code != 200:
                continue
            data = resp.json()
            cuaca_list = data["data"][0]["cuaca"]
            current_weather = cuaca_list[0][0]
            return {
                "temperature_c": float(current_weather.get("t", 0)),
                "humidity_pct": float(current_weather.get("hu", 0)),
                "wind_speed_kmh": float(current_weather.get("ws", 0)),
                "wind_direction": current_weather.get("wd", "-"),
                "condition_desc": current_weather.get("weather_desc", "Berawan"),
                "cloud_cover_pct": float(current_weather.get("tcc", 0)),
                "local_datetime": current_weather.get("local_datetime", ""),
            }
        except Exception:
            continue

    return {
        "temperature_c": 29.0,
        "humidity_pct": 75.0,
        "wind_speed_kmh": 10.0,
        "wind_direction": "-",
        "condition_desc": "Berawan",
        "cloud_cover_pct": 50.0,
        "local_datetime": "",
    }


def fetch_openmeteo_air_quality(locations):
    """Mengambil data kualitas udara (termasuk SO2) secara batch untuk 34 kota"""
    lats = ",".join([str(loc["latitude"]) for loc in locations])
    lons = ",".join([str(loc["longitude"]) for loc in locations])
    url = (
        f"https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={lats}&longitude={lons}"
        f"&current=pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone"
    )
    resp = requests.get(url, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, list) else [data]


def fetch_openmeteo_forecast(locations):
    """Mengambil data pelengkap: terasa seperti, jarak pandang, UV, per jam, dan 7 hari"""
    lats = ",".join([str(loc["latitude"]) for loc in locations])
    lons = ",".join([str(loc["longitude"]) for loc in locations])
    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lats}&longitude={lons}"
        f"&current=apparent_temperature,precipitation,visibility,uv_index"
        f"&hourly=temperature_2m,precipitation_probability,weather_code"
        f"&daily=weather_code,temperature_2m_max,temperature_2m_min,precipitation_probability_max"
        f"&timezone=Asia%2FJakarta&forecast_days=7"
    )
    resp = requests.get(url, timeout=20)
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, list) else [data]


def weather_code_to_text(code):
    mapping = {
        0: "Cerah",
        1: "Cerah Berawan",
        2: "Berawan",
        3: "Berawan Tebal",
        45: "Berkabut",
        48: "Kabut Tebal",
        51: "Gerimis Ringan",
        53: "Gerimis",
        55: "Gerimis Lebat",
        61: "Hujan Ringan",
        63: "Hujan Sedang",
        65: "Hujan Lebat",
        80: "Hujan Lokal",
        81: "Hujan Sedang",
        82: "Hujan Sangat Lebat",
        95: "Hujan Petir",
        96: "Hujan Petir",
        99: "Hujan Petir Lebat",
    }
    return mapping.get(int(code or 0), "Berawan")


def determine_aqi_status(pm25_value, thresholds):
    for th in thresholds:
        if float(th["min_value"]) <= pm25_value <= float(th["max_value"]):
            return th
    return thresholds[-1]


def run_etl_job():
    now_wib = datetime.now(WIB)
    print(f"\n[{now_wib.strftime('%Y-%m-%d %H:%M:%S')} WIB] Memulai siklus ETL MyWeather...")

    conn = get_pg_connection()
    cur = conn.cursor()

    try:
        # 1. EXTRACT: Master lokasi & ambang batas dari PostgreSQL
        cur.execute("""
            SELECT location_id, adm4_code, city_name, province, latitude, longitude 
            FROM locations ORDER BY location_id;
        """)
        loc_rows = cur.fetchall()
        locations = [
            {
                "location_id": r[0],
                "adm4_code": r[1],
                "city_name": r[2],
                "province": r[3],
                "latitude": float(r[4]),
                "longitude": float(r[5]),
            }
            for r in loc_rows
        ]

        cur.execute("""
            SELECT threshold_id, min_value, max_value, status_label, color_code, recommendation 
            FROM aqi_thresholds ORDER BY min_value;
        """)
        th_rows = cur.fetchall()
        thresholds = [
            {
                "threshold_id": r[0],
                "min_value": float(r[1]),
                "max_value": float(r[2]),
                "status_label": r[3],
                "color_code": r[4],
                "recommendation": r[5],
            }
            for r in th_rows
        ]

        # 2. EXTRACT: Data batch Open-Meteo (Air Quality + Forecast)
        aq_results = fetch_openmeteo_air_quality(locations)
        fc_results = fetch_openmeteo_forecast(locations)

        mongo_documents = []
        alerts_triggered = 0

        # 3. TRANSFORM & LOAD
        for i, loc in enumerate(locations):
            bmkg_data = fetch_bmkg_weather(loc["adm4_code"])

            aq_curr = aq_results[i].get("current", {}) if i < len(aq_results) else {}
            pm25 = round(float(aq_curr.get("pm2_5") or 0), 1)
            pm10 = round(float(aq_curr.get("pm10") or 0), 1)
            co = round(float(aq_curr.get("carbon_monoxide") or 0), 1)
            no2 = round(float(aq_curr.get("nitrogen_dioxide") or 0), 1)
            so2 = round(float(aq_curr.get("sulphur_dioxide") or 0), 1)
            o3 = round(float(aq_curr.get("ozone") or 0), 1)

            fc_item = fc_results[i] if i < len(fc_results) else {}
            fc_curr = fc_item.get("current", {})
            apparent_temp = round(float(fc_curr.get("apparent_temperature") or bmkg_data["temperature_c"]), 1)
            precipitation = round(float(fc_curr.get("precipitation") or 0), 1)
            visibility_km = round(float(fc_curr.get("visibility") or 8000) / 1000.0, 1)
            uv_index = round(float(fc_curr.get("uv_index") or 5.0), 1)

            # Susun prakiraan 8 jam ke depan mulai dari jam sekarang
            hourly_data = fc_item.get("hourly", {})
            h_times = hourly_data.get("time", [])
            h_temps = hourly_data.get("temperature_2m", [])
            h_probs = hourly_data.get("precipitation_probability", [])
            h_codes = hourly_data.get("weather_code", [])

            current_hour_str = now_wib.strftime("%Y-%m-%dT%H:00")
            start_idx = 0
            for idx, t_str in enumerate(h_times):
                if t_str >= current_hour_str:
                    start_idx = idx
                    break

            hourly_forecast = []
            for h_i in range(start_idx, min(start_idx + 8, len(h_times))):
                jam = h_times[h_i].split("T")[1][:5]
                hourly_forecast.append({
                    "time": jam,
                    "temp": round(float(h_temps[h_i] or 29)),
                    "rain_prob": int(h_probs[h_i] or 0),
                    "condition": weather_code_to_text(h_codes[h_i]),
                })

            # Susun prakiraan 7 hari ke depan
            daily_data = fc_item.get("daily", {})
            d_times = daily_data.get("time", [])
            d_codes = daily_data.get("weather_code", [])
            d_max = daily_data.get("temperature_2m_max", [])
            d_min = daily_data.get("temperature_2m_min", [])
            d_probs = daily_data.get("precipitation_probability_max", [])

            hari_id = ["Sen", "Sel", "Rab", "Kam", "Jum", "Sab", "Min"]
            bulan_id = ["", "Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"]
            daily_forecast = []
            for d_i in range(min(7, len(d_times))):
                dt_obj = datetime.strptime(d_times[d_i], "%Y-%m-%d")
                label_hari = f"{hari_id[dt_obj.weekday()]}, {dt_obj.day} {bulan_id[dt_obj.month]}"
                daily_forecast.append({
                    "date_label": label_hari,
                    "condition": weather_code_to_text(d_codes[d_i]),
                    "temp_min": round(float(d_min[d_i] or 24)),
                    "temp_max": round(float(d_max[d_i] or 31)),
                    "rain_prob": int(d_probs[d_i] or 0),
                })

            matched_threshold = determine_aqi_status(pm25, thresholds)

            doc = {
                "location_id": loc["location_id"],
                "adm4_code": loc["adm4_code"],
                "city_name": loc["city_name"],
                "province": loc["province"],
                "coordinates": {"lat": loc["latitude"], "lon": loc["longitude"]},
                "recorded_at": now_wib.isoformat(),
                "timestamp_epoch": int(now_wib.timestamp()),
                "weather_bmkg": {
                    **bmkg_data,
                    "apparent_temp_c": apparent_temp,
                    "precipitation_mm": precipitation,
                    "visibility_km": visibility_km,
                    "uv_index": uv_index,
                },
                "air_quality_openmeteo": {
                    "pm2_5": pm25,
                    "pm10": pm10,
                    "carbon_monoxide": co,
                    "nitrogen_dioxide": no2,
                    "sulphur_dioxide": so2,
                    "ozone": o3,
                },
                "hourly_forecast": hourly_forecast,
                "daily_forecast": daily_forecast,
                "aqi_status": {
                    "label": matched_threshold["status_label"],
                    "color": matched_threshold["color_code"],
                    "recommendation": matched_threshold["recommendation"],
                },
            }
            mongo_documents.append(doc)

            # Simpan log ke PostgreSQL jika polusi Tidak Sehat / Berbahaya atau hujan petir/lebat
            if matched_threshold["status_label"] in ["Tidak Sehat", "Berbahaya"] or "Lebat" in bmkg_data["condition_desc"] or "Petir" in bmkg_data["condition_desc"]:
                cur.execute(
                    """
                    INSERT INTO alert_logs (location_id, threshold_id, recorded_pm25, weather_condition)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (
                        loc["location_id"],
                        matched_threshold["threshold_id"],
                        pm25,
                        bmkg_data["condition_desc"],
                    ),
                )
                alerts_triggered += 1

            time.sleep(0.08)

        if mongo_documents:
            readings_collection.insert_many(mongo_documents)
            conn.commit()
            with open("latest_extracted_dataset.json", "w", encoding="utf-8") as f:
                json.dump(mongo_documents, f, ensure_ascii=False, indent=2, default=str)

        print(f"Selesai! {len(mongo_documents)} kota tersimpan ke MongoDB, {alerts_triggered} log masuk ke Supabase.")

    except Exception as e:
        conn.rollback()
        print(f"Error saat ETL: {e}")
        raise e
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    run_etl_job()
    schedule.every(5).minutes.do(run_etl_job)
    print("Scheduler ETL MyWeather aktif (setiap 5 menit). Tekan Ctrl+C untuk berhenti.")
    while True:
        schedule.run_pending()
        time.sleep(1)