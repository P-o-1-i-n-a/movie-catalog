
from fastapi import FastAPI

app = FastAPI(
    title="Movie Catalog API",
    description="API для каталога фильмов и сериалов",
    version="1.0.0"
)

@app.get("/")
def read_root():
    return {"message": "Добро пожаловать в каталог фильмов и сериалов!"}
