import os
import time
import json
import requests
import psycopg2
import schedule
from datetime import datetime, timezone, timedelta
from pymongo import MongoClient
from dotenv import load_dotenv

# Muat variabel koneksi dari file .env
load_dotenv()

SUPABASE_URI = os.getenv("SUPABASE_URI")
MONGO_URI = os.getenv("MONGO_URI")

# Zona waktu WIB (UTC+7)
WIB = timezone(timedelta(hours=7))

# Koneksi MongoDB Atlas
mongo_client = MongoClient(MONGO_URI)
mongo_db = mongo_client["hybrid_environment_db"]
readings_collection = mongo_db["weather_air_readings"]

# Buat index waktu & kota di MongoDB agar query dashboard cepat
readings_collection.create_index([("recorded_at", -1)])
readings_collection.create_index([("adm4_code", 1)])


def get_pg_connection():
    return psycopg2.connect(SUPABASE_URI)


def fetch_bmkg_weather(adm4_code):
    """EXTRACT 1: Ambil data prakiraan cuaca resmi dari API Publik BMKG dengan auto-fallback"""
    headers = {"User-Agent": "HybridWeatherCapstone/1.0"}
    prefix = adm4_code.rsplit(".", 1)[0]
    candidates = [
        adm4_code,
        f"{prefix}.1002", f"{prefix}.1003", f"{prefix}.1004",
        f"{prefix}.2001", f"{prefix}.2002"
    ]
    # Hapus duplikat sambil menjaga urutan
    candidates = list(dict.fromkeys(candidates))

    for code in candidates:
        url = f"https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4={code}"
        try:
            resp = requests.get(url, headers=headers, timeout=8)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            data = resp.json()

            current_weather = data["data"][0]["cuaca"][0][0]
            return {
                "temperature_c": float(current_weather.get("t", 0)),
                "humidity_pct": float(current_weather.get("hu", 0)),
                "wind_speed_kmh": float(current_weather.get("ws", 0)),
                "wind_direction": current_weather.get("wd", "-"),
                "condition_desc": current_weather.get("weather_desc", "Tidak diketahui"),
                "analysis_date": current_weather.get("analysis_date", ""),
                "resolved_adm4": code
            }
        except Exception:
            continue

    # Fallback aman jika API BMKG kota tersebut sedang down agar data Open-Meteo tetap masuk
    return {
        "temperature_c": 27.0,
        "humidity_pct": 75.0,
        "wind_speed_kmh": 10.0,
        "wind_direction": "Variable",
        "condition_desc": "Berawan (Fallback)",
        "analysis_date": "",
        "resolved_adm4": adm4_code
    }

def fetch_openmeteo_air_quality(locations):
    """EXTRACT 2: Ambil data kualitas udara (PM2.5, PM10, CO, NO2, O3) secara batch dari Open-Meteo"""
    lats = ",".join([str(loc["latitude"]) for loc in locations])
    lons = ",".join([str(loc["longitude"]) for loc in locations])

    url = (
        f"https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={lats}&longitude={lons}"
        f"&current=pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,ozone"
    )
    try:
        resp = requests.get(url, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        return data if isinstance(data, list) else [data]
    except Exception as e:
        print(f"  [!] Gagal mengambil data Open-Meteo: {e}")
        return []


def determine_aqi_status(pm25_value, thresholds):
    """TRANSFORM: Cocokkan nilai PM2.5 dengan tabel aturan aqi_thresholds dari PostgreSQL"""
    for th in thresholds:
        if float(th["min_value"]) <= pm25_value <= float(th["max_value"]):
            return th
    return thresholds[0]


def run_etl_job():
    now_wib = datetime.now(WIB)
    print(f"\n[{now_wib.strftime('%Y-%m-%d %H:%M:%S')} WIB] Memulai siklus Automated ETL...")

    conn = get_pg_connection()
    cur = conn.cursor()

    # 1. Baca daftar kota & aturan ambang batas dari PostgreSQL (Supabase)
    cur.execute("SELECT location_id, adm4_code, city_name, province, latitude, longitude FROM locations ORDER BY location_id;")
    loc_rows = cur.fetchall()
    locations = [
        {
            "location_id": r[0], "adm4_code": r[1], "city_name": r[2],
            "province": r[3], "latitude": float(r[4]), "longitude": float(r[5])
        }
        for r in loc_rows
    ]

    cur.execute("SELECT threshold_id, min_value, max_value, status_label, color_code, recommendation FROM aqi_thresholds ORDER BY min_value;")
    th_rows = cur.fetchall()
    thresholds = [
        {
            "threshold_id": r[0], "min_value": float(r[1]), "max_value": float(r[2]),
            "status_label": r[3], "color_code": r[4], "recommendation": r[5]
        }
        for r in th_rows
    ]

    # 2. Extract data polusi Open-Meteo untuk semua 34 kota sekaligus (1 request)
    aqi_results = fetch_openmeteo_air_quality(locations)
    if not aqi_results or len(aqi_results) != len(locations):
        print("  [!] Sinkronisasi jumlah kota Open-Meteo gagal, melewati siklus ini.")
        cur.close()
        conn.close()
        return

    mongo_documents = []
    alert_count = 0

    # 3. Loop tiap kota: Extract BMKG -> Transform & Gabungkan -> Load ke MongoDB & PostgreSQL
    for idx, loc in enumerate(locations):
        bmkg_data = fetch_bmkg_weather(loc["adm4_code"])
        if not bmkg_data:
            time.sleep(0.4)
            continue

        om_current = aqi_results[idx].get("current", {})
        pm25 = float(om_current.get("pm2_5") or 0.0)
        pm10 = float(om_current.get("pm10") or 0.0)
        co = float(om_current.get("carbon_monoxide") or 0.0)
        no2 = float(om_current.get("nitrogen_dioxide") or 0.0)
        o3 = float(om_current.get("ozone") or 0.0)

        matched_threshold = determine_aqi_status(pm25, thresholds)

        # Susun dokumen gabungan untuk MongoDB (NoSQL)
        doc = {
            "location_id": loc["location_id"],
            "adm4_code": loc["adm4_code"],
            "city_name": loc["city_name"],
            "province": loc["province"],
            "recorded_at": now_wib.isoformat(),
            "timestamp_epoch": int(now_wib.timestamp()),
            "weather_bmkg": {
                "temperature_c": bmkg_data["temperature_c"],
                "humidity_pct": bmkg_data["humidity_pct"],
                "wind_speed_kmh": bmkg_data["wind_speed_kmh"],
                "wind_direction": bmkg_data["wind_direction"],
                "condition_desc": bmkg_data["condition_desc"]
            },
            "air_quality_openmeteo": {
                "pm2_5": pm25,
                "pm10": pm10,
                "carbon_monoxide": co,
                "nitrogen_dioxide": no2,
                "ozone": o3
            },
            "aqi_status": {
                "label": matched_threshold["status_label"],
                "color": matched_threshold["color_code"],
                "recommendation": matched_threshold["recommendation"]
            },
            "source_metadata": {
                "bmkg_analysis_date": bmkg_data["analysis_date"],
                "openmeteo_elevation": aqi_results[idx].get("elevation", 0)
            }
        }
        mongo_documents.append(doc)

        # LOAD KE POSTGRESQL: Jika polusi "Tidak Sehat" atau "Berbahaya", catat ke alert_logs
        if matched_threshold["status_label"] in ["Tidak Sehat", "Berbahaya"]:
            cur.execute(
                """
                INSERT INTO alert_logs (location_id, threshold_id, recorded_pm25, weather_condition)
                VALUES (%s, %s, %s, %s)
                """,
                (loc["location_id"], matched_threshold["threshold_id"], pm25, bmkg_data["condition_desc"])
            )
            alert_count += 1

        print(f"  -> {loc['city_name']}: {bmkg_data['temperature_c']}°C ({bmkg_data['condition_desc']}) | PM2.5: {pm25} µg/m³ [{matched_threshold['status_label']}]")
        time.sleep(0.4)

    # 4. LOAD KE MONGODB: Simpan seluruh hasil gabungan ke collection weather_air_readings
    if mongo_documents:
        readings_collection.insert_many(mongo_documents)
        conn.commit()
        print(f"[SUKSES] {len(mongo_documents)} dokumen tersimpan ke MongoDB | {alert_count} peringatan baru dicatat ke Supabase.")

        # Simpan snapshot JSON terbaru sebagai bukti file dataset eksternal
        with open("latest_extracted_dataset.json", "w", encoding="utf-8") as f:
            json.dump(mongo_documents, f, indent=2, default=str)

    cur.close()
    conn.close()


if __name__ == "__main__":
    print("=== HYBRID WEATHER & AIR QUALITY ETL PIPELINE AKTIF ===")
    run_etl_job()

    schedule.every(5).minutes.do(run_etl_job)
    print("\nMenunggu jadwal otomatisasi berikutnya (setiap 5 menit)... Tekan Ctrl+C untuk berhenti.")

    try:
        while True:
            schedule.run_pending()
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[INFO] Automated ETL Pipeline dihentikan dengan aman oleh pengguna.")