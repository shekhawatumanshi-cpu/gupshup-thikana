import asyncio
import logging
import os
import uuid
from contextlib import suppress
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import List, Optional

import bcrypt
import jwt
import requests
from dotenv import load_dotenv
from fastapi import APIRouter, Depends, FastAPI, File, Form, Header, HTTPException, Query, Request, UploadFile
from fastapi.responses import Response
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, ConfigDict, Field
from pymongo import ASCENDING, DESCENDING, IndexModel
from starlette.middleware.cors import CORSMiddleware

ROOT_DIR = Path(__file__).parent
load_dotenv(ROOT_DIR / ".env")
logger = logging.getLogger(__name__)
mongo_url = os.environ["MONGO_URL"]
client = AsyncIOMotorClient(mongo_url)
db = client[os.environ["DB_NAME"]]
JWT_ALGORITHM = "HS256"
STORAGE_BASE = (os.environ.get("INTEGRATION_PROXY_URL") or "").strip() or "https://integrations.emergentagent.com"
STORAGE_URL = STORAGE_BASE.rstrip("/") + "/objstore/api/v1/storage"
APP_NAME = "gupshup-thikana"
storage_key: Optional[str] = None

INDEXES: dict[str, list[IndexModel]] = {
    "status_checks": [IndexModel([("id", ASCENDING)], name="id", unique=True), IndexModel([("timestamp", DESCENDING)], name="timestamp_desc")],
    "menu_items": [IndexModel([("id", ASCENDING)], name="id", unique=True), IndexModel([("sort_order", ASCENDING)], name="sort_order_idx")],
}

SEED_MENU = [
    ("Margherita Pizza", 350, "Pizzas", "Classic tomato, basil & mozzarella", "https://images.unsplash.com/photo-1593560708920-61dd98c46a4e?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Cheese Burst Pizza", 399, "Pizzas", "The one with extra joy", "https://images.unsplash.com/photo-1593560708920-61dd98c46a4e?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Italian Pizza", 299, "Pizzas", "Herbs, olives & garden crunch", "https://images.unsplash.com/photo-1593560708920-61dd98c46a4e?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Cheese Corn Tomato Pizza", 499, "Pizzas", "Sweet corn, tomato, molten cheese", "https://images.unsplash.com/photo-1593560708920-61dd98c46a4e?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Dragon Style Pizza", 399, "Pizzas", "A little fire, a lot of flavour", "https://images.unsplash.com/photo-1593560708920-61dd98c46a4e?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Makhani Creamy Pasta", 399, "Pastas", "Silky, spiced & deeply comforting", "https://images.unsplash.com/photo-1613564834361-9436948817d1?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Kadhai Pasta", 399, "Pastas", "Desi masala meets Italian twirl", "https://images.unsplash.com/photo-1613564834361-9436948817d1?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Mac & Cheese Pasta", 450, "Pastas", "Golden, gooey, gone in minutes", "https://images.unsplash.com/photo-1613564834361-9436948817d1?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Red Sauce Pasta", 280, "Pastas", "Bright tomato, basil & garlic", "https://images.unsplash.com/photo-1613564834361-9436948817d1?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Paneer Korma Sandwich", 350, "Grilled & Burgers", "Royal paneer in toasted bread", "https://images.unsplash.com/photo-1573821663912-569905455b1c?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Smoky Veg Grilled Sandwich", 350, "Grilled & Burgers", "Charred edges, fresh crunch", "https://images.unsplash.com/photo-1573821663912-569905455b1c?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Veg Grilled Sandwich", 250, "Grilled & Burgers", "The neighbourhood classic", "https://images.unsplash.com/photo-1573821663912-569905455b1c?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Cheese Burger", 250, "Grilled & Burgers", "Stacked with a golden smile", "https://images.unsplash.com/photo-1573821663912-569905455b1c?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Mayonnaise Sandwich", 99, "Grilled & Burgers", "Simple, creamy, satisfying", "https://images.unsplash.com/photo-1573821663912-569905455b1c?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Nachos Bhel", 199, "Chaat & Snacks", "Crunchy, chatpata, totally addictive", "https://images.unsplash.com/photo-1590947132387-155cc02f3212?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Crunchy Chaat Kurkure", 199, "Chaat & Snacks", "A playful Jaipur-style bite", "https://images.unsplash.com/photo-1590947132387-155cc02f3212?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Crispy Corn", 299, "Chaat & Snacks", "Tiny kernels, big crunch", "https://images.unsplash.com/photo-1590947132387-155cc02f3212?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Cheese Nachos", 250, "Chaat & Snacks", "Melted cheese, salsa & spice", "https://images.unsplash.com/photo-1590947132387-155cc02f3212?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Hazelnut Cold Coffee", 350, "Drinks", "Roasted, chilled & cloud-topped", "https://images.unsplash.com/photo-1553787499-6f9133860278?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Paan Shake", 350, "Drinks", "A sweet after-hours ritual", "https://images.unsplash.com/photo-1553787499-6f9133860278?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Bull Mojito", 350, "Drinks", "Bright, fizzy, made for gossip", "https://images.unsplash.com/photo-1527678357412-ef45dfbd9ecc?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Pina Colada Mocktail", 300, "Drinks", "A mini holiday in a glass", "https://images.unsplash.com/photo-1527678357412-ef45dfbd9ecc?crop=entropy&cs=srgb&fm=jpg&q=85"),
    ("Strawberry Shake", 250, "Drinks", "Pink, creamy, nostalgic", "https://images.unsplash.com/photo-1553787499-6f9133860278?crop=entropy&cs=srgb&fm=jpg&q=85"),
]

class StatusCheck(BaseModel):
    model_config = ConfigDict(extra="ignore")
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    client_name: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class StatusCheckCreate(BaseModel):
    client_name: str

class BookingCreate(BaseModel):
    name: str = Field(min_length=2, max_length=80)
    phone: str = Field(min_length=7, max_length=20)
    date: str
    time_slot: str
    guests: int = Field(ge=1, le=100)
    occasion: str
    requests: str = Field(default="", max_length=500)

class Booking(BookingCreate):
    model_config = ConfigDict(extra="ignore")
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

class MenuItem(BaseModel):
    model_config = ConfigDict(extra="ignore")
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    name: str = Field(min_length=2, max_length=100)
    price: int = Field(ge=0, le=100000)
    category: str = Field(min_length=2, max_length=60)
    description: str = Field(default="", max_length=300)
    image_url: Optional[str] = None
    image_path: Optional[str] = None
    sort_order: int = 0

class MenuItemInput(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    price: int = Field(ge=0, le=100000)
    category: str = Field(min_length=2, max_length=60)
    description: str = Field(default="", max_length=300)

app = FastAPI()
api_router = APIRouter(prefix="/api")

def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")

def verify_password(plain_password: str, saved_password: str) -> bool:
    return bcrypt.checkpw(plain_password.encode("utf-8"), saved_password.encode("utf-8"))

def create_admin_token() -> str:
    return jwt.encode({"sub": "owner", "role": "admin", "exp": datetime.now(timezone.utc) + timedelta(hours=8)}, os.environ["JWT_SECRET"], algorithm=JWT_ALGORITHM)

async def require_admin(request: Request, authorization: Optional[str] = Header(default=None)) -> dict:
    token = request.cookies.get("admin_access_token")
    if not token and authorization and authorization.startswith("Bearer "):
        token = authorization[7:]
    if not token:
        raise HTTPException(status_code=401, detail="Owner login required")
    try:
        payload = jwt.decode(token, os.environ["JWT_SECRET"], algorithms=[JWT_ALGORITHM])
        if payload.get("role") != "admin" or payload.get("sub") != "owner":
            raise HTTPException(status_code=401, detail="Invalid owner session")
        return payload
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(status_code=401, detail="Owner session expired") from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status_code=401, detail="Invalid owner session") from exc

def init_storage(force: bool = False) -> str:
    global storage_key
    if storage_key and not force:
        return storage_key
    response = requests.post(f"{STORAGE_URL}/init", json={"emergent_key": os.environ["EMERGENT_LLM_KEY"]}, timeout=30)
    response.raise_for_status()
    storage_key = response.json()["storage_key"]
    return storage_key

def put_object(path: str, data: bytes, content_type: str) -> dict:
    response = requests.put(f"{STORAGE_URL}/objects/{path}", headers={"X-Storage-Key": init_storage(), "Content-Type": content_type}, data=data, timeout=120)
    if response.status_code == 404:
        response = requests.put(f"{STORAGE_URL}/objects/{path}", headers={"X-Storage-Key": init_storage(force=True), "Content-Type": content_type}, data=data, timeout=120)
    response.raise_for_status()
    return response.json()

def get_object(path: str) -> tuple[bytes, str]:
    response = requests.get(f"{STORAGE_URL}/objects/{path}", headers={"X-Storage-Key": init_storage()}, timeout=60)
    if response.status_code == 404:
        response = requests.get(f"{STORAGE_URL}/objects/{path}", headers={"X-Storage-Key": init_storage(force=True)}, timeout=60)
    response.raise_for_status()
    return response.content, response.headers.get("Content-Type", "application/octet-stream")

async def ensure_indexes() -> None:
    for collection, models in INDEXES.items():
        for model in models:
            try:
                await db[collection].create_indexes([model])
            except Exception as exc:
                logger.error("ensure_indexes(%s): %s", collection, exc)

async def seed_menu() -> None:
    if await db.menu_items.count_documents({}) > 0:
        return
    docs = [{"id": str(uuid.uuid4()), "name": name, "price": price, "category": category, "description": description, "image_url": image_url, "image_path": None, "sort_order": index} for index, (name, price, category, description, image_url) in enumerate(SEED_MENU)]
    await db.menu_items.insert_many(docs)

@api_router.get("/")
async def root():
    return {"message": "Gupshup Thikana API"}

@api_router.post("/admin/login")
async def admin_login(password: str = Form(...)):
    if not verify_password(password, hash_password(os.environ["OWNER_ADMIN_PASSWORD"])):
        raise HTTPException(status_code=401, detail="Incorrect owner password")
    token = create_admin_token()
    return {"token": token, "role": "admin"}

@api_router.post("/admin/logout")
async def admin_logout():
    return {"ok": True}

@api_router.get("/menu", response_model=List[MenuItem])
async def get_menu():
    return await db.menu_items.find({"is_deleted": {"$ne": True}}, {"_id": 0}).sort("sort_order", ASCENDING).to_list(100)

@api_router.post("/admin/menu", response_model=MenuItem)
async def create_menu_item(input: MenuItemInput, _: dict = Depends(require_admin)):
    item = MenuItem(**input.model_dump(), sort_order=await db.menu_items.count_documents({}))
    await db.menu_items.insert_one({**item.model_dump(), "is_deleted": False})
    return item

@api_router.put("/admin/menu/{item_id}", response_model=MenuItem)
async def update_menu_item(item_id: str, input: MenuItemInput, _: dict = Depends(require_admin)):
    existing = await db.menu_items.find_one({"id": item_id, "is_deleted": {"$ne": True}}, {"_id": 0})
    if not existing:
        raise HTTPException(status_code=404, detail="Menu item not found")
    update = input.model_dump()
    await db.menu_items.update_one({"id": item_id}, {"$set": update})
    existing.update(update)
    return existing

@api_router.delete("/admin/menu/{item_id}")
async def delete_menu_item(item_id: str, _: dict = Depends(require_admin)):
    result = await db.menu_items.update_one({"id": item_id, "is_deleted": {"$ne": True}}, {"$set": {"is_deleted": True, "deleted_at": datetime.now(timezone.utc).isoformat()}})
    if not result.modified_count:
        raise HTTPException(status_code=404, detail="Menu item not found")
    return {"ok": True}

@api_router.post("/admin/menu/{item_id}/photo", response_model=MenuItem)
async def upload_menu_photo(item_id: str, file: UploadFile = File(...), _: dict = Depends(require_admin)):
    if file.content_type not in {"image/jpeg", "image/png", "image/webp"}:
        raise HTTPException(status_code=415, detail="Upload a JPG, PNG, or WEBP image")
    data = await file.read()
    if len(data) > 5 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="Images must be 5 MB or smaller")
    existing = await db.menu_items.find_one({"id": item_id, "is_deleted": {"$ne": True}}, {"_id": 0})
    if not existing:
        raise HTTPException(status_code=404, detail="Menu item not found")
    extension = (file.filename or "photo.jpg").rsplit(".", 1)[-1].lower()
    path = f"{APP_NAME}/menu/{item_id}/{uuid.uuid4()}.{extension}"
    result = put_object(path, data, file.content_type)
    await db.menu_items.update_one({"id": item_id}, {"$set": {"image_path": result["path"], "image_url": None}})
    existing["image_path"] = result["path"]
    existing["image_url"] = None
    return existing

@api_router.get("/files/{path:path}")
async def download_file(path: str):
    try:
        data, content_type = get_object(path)
    except requests.HTTPError as exc:
        raise HTTPException(status_code=404, detail="File not found") from exc
    return Response(content=data, media_type=content_type)

@api_router.post("/bookings", response_model=Booking)
async def create_booking(input: BookingCreate):
    booking = Booking(**input.model_dump())
    doc = booking.model_dump()
    doc["created_at"] = doc["created_at"].isoformat()
    await db.bookings.insert_one(doc)
    return booking

@api_router.post("/status", response_model=StatusCheck)
async def create_status_check(input: StatusCheckCreate):
    status_obj = StatusCheck(**input.model_dump())
    doc = status_obj.model_dump()
    doc["timestamp"] = doc["timestamp"].isoformat()
    await db.status_checks.insert_one(doc)
    return status_obj

@api_router.get("/status", response_model=List[StatusCheck])
async def get_status_checks(limit: int = Query(20, ge=1, le=100)):
    checks = await db.status_checks.find({}, {"_id": 0}).sort("timestamp", -1).limit(limit).to_list(limit)
    for check in checks:
        if isinstance(check["timestamp"], str):
            check["timestamp"] = datetime.fromisoformat(check["timestamp"])
    return checks

app.include_router(api_router)
app.add_middleware(CORSMiddleware, allow_credentials=False, allow_origins=os.environ.get("CORS_ORIGINS", "*").split(","), allow_methods=["*"], allow_headers=["*"])

@app.on_event("startup")
async def startup():
    app.state.index_task = asyncio.create_task(ensure_indexes())
    await seed_menu()
    try:
        init_storage()
        logger.info("Managed storage initialized")
    except Exception as exc:
        logger.warning("Managed storage will initialize on first photo upload: %s", exc)

@app.on_event("shutdown")
async def shutdown_db_client():
    app.state.index_task.cancel()
    with suppress(asyncio.CancelledError):
        await app.state.index_task
    client.close()