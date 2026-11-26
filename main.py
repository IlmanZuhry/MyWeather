import os
import traceback
import psycopg2
from datetime import datetime, timezone, timedelta
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

SUPABASE_URI = os.getenv("SUPABASE_URI")
MONGO_URI = os.getenv("MONGO_URI")

app = FastAPI(title="MyWeather - Pantau Cuaca & Kualitas Udara")

_mongo_client = None


def get_readings_collection():
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(
            MONGO_URI,
            serverSelectionTimeoutMS=20000,
            connectTimeoutMS=20000,
        )
    return _mongo_client["hybrid_environment_db"]["weather_air_readings"]


def get_pg_connection():
    return psycopg2.connect(SUPABASE_URI)


def format_jam_wib(iso_str):
    if not iso_str:
        return "-"
    try:
        dt = datetime.fromisoformat(iso_str)
        return dt.strftime("%H.%M WIB")
    except Exception:
        return "-"


@app.get("/", response_class=HTMLResponse)
def serve_dashboard():
    with open("index.html", "r", encoding="utf-8") as f:
        return f.read()


@app.get("/api/dashboard-data")
def get_dashboard_data():
    """Menggabungkan data Relasional (Supabase) dan NoSQL Time-Series (MongoDB) untuk UI MyWeather"""
    try:
        conn = get_pg_connection()
        cur = conn.cursor()

        # 1. Ambil master data 34 kota & koordinatnya dari PostgreSQL (Supabase)
        cur.execute("""
            SELECT location_id, adm4_code, city_name, province, latitude, longitude 
            FROM locations ORDER BY location_id;
        """)
        loc_rows = cur.fetchall()
        locations_by_id = {
            r[0]: {
                "location_id": r[0],
                "adm4_code": r[1],
                "city_name": r[2],
                "province": r[3],
                "latitude": float(r[4]),
                "longitude": float(r[5]),
            }
            for r in loc_rows
        }

        # 2. Ambil 20 log peringatan terbaru (JOIN 3 tabel relasional di Supabase)
        cur.execute("""
            SELECT 
                a.alert_id,
                l.city_name,
                l.province,
                t.status_label,
                t.color_code,
                a.recorded_pm25,
                a.weather_condition,
                TO_CHAR(a.alert_time AT TIME ZONE 'Asia/Jakarta', 'DD Mon, HH24.MI') as waktu
            FROM alert_logs a
            JOIN locations l ON a.location_id = l.location_id
            JOIN aqi_thresholds t ON a.threshold_id = t.threshold_id
            ORDER BY a.alert_time DESC
            LIMIT 20;
        """)
        alert_rows = cur.fetchall()
        alerts = [
            {
                "alert_id": r[0],
                "city_name": r[1],
                "province": r[2],
                "status_label": r[3],
                "color_code": r[4],
                "recorded_pm25": float(r[5]),
                "weather_condition": r[6],
                "triggered_at": r[7],
            }
            for r in alert_rows
        ]

        cur.close()
        conn.close()

        # 3. Ambil pembacaan terbaru untuk setiap kota dari MongoDB
        readings_collection = get_readings_collection()
        pipeline = [
            {"$sort": {"timestamp_epoch": -1}},
            {
                "$group": {
                    "_id": "$location_id",
                    "latest_doc": {"$first": "$$ROOT"},
                }
            },
            {"$project": {"latest_doc._id": 0}},
        ]
        latest_mongo = list(readings_collection.aggregate(pipeline))

        combined_cities = []
        for item in latest_mongo:
            doc = item["latest_doc"]
            loc_id = doc.get("location_id")
            meta = locations_by_id.get(loc_id)
            if not meta:
                continue

            combined_cities.append({
                "location_id": meta["location_id"],
                "adm4_code": meta["adm4_code"],
                "city_name": meta["city_name"],
                "province": meta["province"],
                "latitude": meta["latitude"],
                "longitude": meta["longitude"],
                "recorded_at": doc.get("recorded_at"),
                "updated_time_wib": format_jam_wib(doc.get("recorded_at")),
                "weather": doc.get("weather_bmkg", {}),
                "air_quality": doc.get("air_quality_openmeteo", {}),
                "hourly_forecast": doc.get("hourly_forecast", []),
                "daily_forecast": doc.get("daily_forecast", []),
                "aqi_status": doc.get("aqi_status", {}),
            })

        combined_cities.sort(key=lambda x: x["city_name"])

        total_mongo_docs = readings_collection.count_documents({})
        wib_now = datetime.now(timezone(timedelta(hours=7)))

        return JSONResponse({
            "server_time_wib": wib_now.strftime("%H.%M WIB"),
            "summary": {
                "total_cities": len(combined_cities),
                "total_mongo_docs": total_mongo_docs,
                "total_alerts": len(alerts),
            },
            "cities": combined_cities,
            "alerts": alerts,
        })

    except Exception as e:
        traceback.print_exc()
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.get("/api/city-history/{location_id}")
def get_city_history(location_id: int):
    """Mengambil 12 pembacaan historis PM2.5 terakhir dari MongoDB untuk grafik Tren 12 Jam"""
    try:
        readings_collection = get_readings_collection()
        cursor = (
            readings_collection.find(
                {"location_id": location_id},
                {"_id": 0, "recorded_at": 1, "air_quality_openmeteo.pm2_5": 1},
            )
            .sort("timestamp_epoch", -1)
            .limit(12)
        )
        docs = list(cursor)
        docs.reverse()

        history = []
        for d in docs:
            jam = "-"
            try:
                dt = datetime.fromisoformat(d.get("recorded_at", ""))
                jam = dt.strftime("%H:%M")
            except Exception:
                pass
            pm25 = d.get("air_quality_openmeteo", {}).get("pm2_5", 0)
            history.append({"time": jam, "pm2_5": pm25})

        return JSONResponse({"location_id": location_id, "history": history})
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.post("/api/trigger-etl")
def trigger_etl_now():
    """Menjalankan siklus ETL secara manual dari tombol Sync di Dashboard"""
    try:
        from etl_pipeline import run_etl_job
        run_etl_job()
        return {"status": "success", "message": "Siklus ETL selesai dan database diperbarui."}
    except Exception as e:
        traceback.print_exc()
        return JSONResponse(status_code=500, content={"status": "error", "message": str(e)})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="127.0.0.1", port=8000, reload=True)