"""Dijalankan oleh tests/test_example.py di proses terpisah (agar metadata SQLModel tidak bentrok)."""

import asyncio
import importlib.util
import sys
from pathlib import Path

import httpx

spec = importlib.util.spec_from_file_location("quickstart", Path(sys.argv[1]))
assert spec and spec.loader
module = importlib.util.module_from_spec(spec)
sys.modules["quickstart"] = module  # FastAPI/Pydantic mencari modul ini saat menyelesaikan anotasi
spec.loader.exec_module(module)
app = module.app


async def main() -> None:
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            admin = {"X-User": "admin"}
            for n, a in (("Ana", 30), ("Budi", 22), ("Citra", 41)):
                assert (await c.post("/heroes", json={"name": n, "age": a}, headers=admin)).status_code == 201
            dup = await c.post("/heroes", json={"name": "Ana"})
            assert dup.status_code == 409 and dup.json()["error"] == "duplicate_entry", dup.text

            page = (await c.get("/heroes", params={"age__gte": 25, "sort": "-age"})).json()
            assert [h["name"] for h in page["items"]] == ["Citra", "Ana"], page
            assert (await c.get("/heroes", params={"q": "bud"})).json()["total"] == 1
            for bad in ("password", "created_at"):  # kolom di luar whitelist klien
                r = await c.get("/heroes", params={"sort": bad})
                assert r.status_code == 400 and r.json()["error"] == "invalid_query", r.text
            assert len((await c.get("/heroes", params={"sort": ""})).json()["items"]) == 3  # ?sort= kosong -> OK

            assert (await c.patch("/heroes/1", json={"age": 31}, headers=admin)).json()["age"] == 31
            assert (await c.delete("/heroes/1", headers=admin)).status_code == 204
            assert (await c.get("/heroes/1")).status_code == 404  # soft-deleted
            acts = [(h["action"], h["actor"]) for h in (await c.get("/heroes/1/history")).json()]
            assert acts == [("create", "admin"), ("update", "admin"), ("soft_delete", "admin")], acts

            imp = (await c.post("/heroes/import", content="name,age\nDewi,50\nEka,x\nBudi,5\n")).json()
            assert (imp["inserted"], imp["skipped"]) == (1, 2), imp  # 'x' bukan angka; 'Budi' duplikat
            csv_lines = (await c.get("/heroes.csv")).text.strip().splitlines()
            assert csv_lines[0] == "id,name,age" and len(csv_lines) == 4, csv_lines  # Budi, Citra, Dewi
    print("EXAMPLE-OK")


asyncio.run(main())
