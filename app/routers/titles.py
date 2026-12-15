from fastapi import APIRouter
from app.schemas import TitleCreate

router = APIRouter(
    prefix="/titles",
    tags=["Фильмы и сериалы"]
)