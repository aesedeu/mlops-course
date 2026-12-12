"""Синхронизация управляемых PDF с отдельной коллекцией Qdrant."""

from functools import lru_cache
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from pypdf import PdfReader
from qdrant_client import QdrantClient, models

from app.config import settings


@lru_cache(maxsize=1)
def get_qdrant():
    return QdrantClient(url=settings.qdrant_url)


@lru_cache(maxsize=1)
def get_embedder():
    from sentence_transformers import SentenceTransformer

    return SentenceTransformer(settings.embedding_model, device="cpu")


def embed(texts: list[str], kind: str):
    # E5 обучалась с разными префиксами для запросов и документов.
    inputs = [f"{kind}: {text}" for text in texts]
    return get_embedder().encode(inputs, normalize_embeddings=True).tolist()


def chunk_text(text: str, size: int = 600, overlap: int = 100):
    text = " ".join(text.split())
    if not 0 <= overlap < size:
        raise ValueError("Нужно 0 <= overlap < size")
    for start in range(0, len(text), size - overlap):
        yield text[start : start + size]
        if start + size >= len(text):
            break


def sync_pdfs(client, collection: str, directory: Path):
    docs = {}
    for path in sorted(directory.glob("*.pdf")):
        text = "\n".join(page.extract_text() or "" for page in PdfReader(path).pages)
        if not text.strip():
            raise ValueError(f"{path.name}: нет текстового слоя")
        for index, chunk in enumerate(chunk_text(text)):
            point_id = str(uuid5(NAMESPACE_URL, f"course-pdf/{path.name}/{index}"))
            docs[point_id] = {
                "source": path.name,
                "text": chunk,
                "origin": "course-pdf",
            }
    if not docs:
        raise ValueError("Нет PDF. Проверьте путь к каталогу.")
    vectors = embed([doc["text"] for doc in docs.values()], "passage")
    if not client.collection_exists(collection):
        client.create_collection(
            collection,
            vectors_config=models.VectorParams(
                size=len(vectors[0]),
                distance=models.Distance.COSINE,
            ),
        )
    points = [
        models.PointStruct(id=key, vector=vector, payload=doc)
        for (key, doc), vector in zip(docs.items(), vectors, strict=True)
    ]
    client.upsert(collection, points=points, wait=True)
    # Убираем устаревшие фрагменты только после успешной записи новой версии.
    stale = models.Filter(
        must=[
            models.FieldCondition(
                key="origin", match=models.MatchValue(value="course-pdf")
            )
        ],
        must_not=[models.HasIdCondition(has_id=list(docs))],
    )
    client.delete(
        collection, points_selector=models.FilterSelector(filter=stale), wait=True
    )
    print(f"[ingest] {collection}: загружено {len(points)} фрагментов")


if __name__ == "__main__":
    sync_pdfs(get_qdrant(), settings.qdrant_collection, Path(settings.pdf_dir))
