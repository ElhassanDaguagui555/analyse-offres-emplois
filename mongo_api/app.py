from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pymongo import MongoClient
from pydantic import BaseModel
from datetime import datetime
import json

app = FastAPI(title="MongoDB Proxy for Grafana")

# CORS pour Grafana
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Connexion MongoDB
client = MongoClient("mongodb://root:rootpassword@mongodb:27017/")
db = client["job_db"]

class MongoQuery(BaseModel):
    collection: str = "job_offers_ds"
    pipeline: list = []
    limit: int = 1000

@app.get("/health")
def health():
    return {"status": "OK"}

@app.post("/query")
def execute_query(query: MongoQuery):
    try:
        # Exécute l'aggregation
        cursor = db[query.collection].aggregate(query.pipeline, allowDiskUse=True)
        result = list(cursor)[:query.limit]  # ← Limite ici, pas sur le cursor
        
        # Format pour Grafana
        for doc in result:
            if "processed_at" in doc and isinstance(doc["processed_at"], str):
                try:
                    doc["time"] = datetime.fromisoformat(doc["processed_at"].replace("Z", "+00:00"))
                except:
                    pass  # Ignore les dates mal formattées
        
        return {
            "results": result,
            "count": len(result),
            "query_time": datetime.now().isoformat()
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)