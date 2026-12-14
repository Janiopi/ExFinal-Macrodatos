#!/usr/bin/env python3
import argparse
import csv
import hashlib
import json
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
import re
import shutil
import unicodedata
from urllib.error import HTTPError
from urllib.parse import urljoin, unquote, urlsplit
from urllib.request import urlopen
from zipfile import ZipFile

FICHA = ("https://www.datosabiertos.gob.pe/dataset/"
         "sien-sistema-de-informaci%C3%B3n-del-estado-nutricional-de-ni%C3%B1os-y-gestantes-per%C3%BA-inscenan")


def log(**event):
    print(json.dumps(dict(fecha=datetime.now(timezone.utc).isoformat(), **event),
                     ensure_ascii=False), flush=True)


class Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []
        self.link = None

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            attrs = dict(attrs)
            self.link = [attrs.get("href", ""), attrs.get("title") or ""]

    def handle_data(self, data):
        if self.link is not None:
            self.link[1] += " " + data

    def handle_endtag(self, tag):
        if tag == "a" and self.link is not None:
            self.links.append(self.link)
            self.link = None


def request(url):
    try:
        response = urlopen(url, timeout=40)
    except HTTPError as error:
        log(url=url, url_final=error.geturl(), http=error.code)
        raise
    log(url=url, url_final=response.geturl(), http=response.status,
        ultima_modificacion=response.headers.get("Last-Modified"))
    return response


def links(url):
    parser = Links()
    with request(url) as response:
        parser.feed(response.read().decode("utf-8", "replace"))
        return [(urljoin(response.geturl(), path), title) for path, title in parser.links]


def matching(title):
    text = unicodedata.normalize("NFKD", unquote(title).lower()).encode("ascii", "ignore").decode()
    period = re.search(r"(?:primer[o]?\s+semestre.*2026|2026[\s_-]+(?:1|i)\b|2026.*primer[o]?\s+semestre)", text)
    return bool(period and re.search(r"ninos[\s_-]+menores[\s_-]+de[\s_-]+5", text))


def discover(ficha):
    candidates = [(url, title) for url, title in links(ficha) if matching(title + " " + url)]
    direct = {url for url, _ in candidates if urlsplit(url).path.lower().endswith(".zip")}
    if not direct:
        for page in sorted({url for url, _ in candidates if url != ficha and "/dataset/" in url}):
            direct.update(url for url, _ in links(page) if urlsplit(url).path.lower().endswith(".zip"))
    if len(direct) != 1:
        raise ValueError(f"Se esperaba un ZIP inequívoco del SIEN-HIS 2026-I: {sorted(direct)}")
    return direct.pop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("work", type=Path)
    parser.add_argument("--ficha", default=FICHA)
    parser.add_argument("--zip", type=Path)
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=False)
    archive = args.zip
    if archive is None:
        url = discover(args.ficha)
        archive = args.work / "sien-2026-I.zip"
        with request(url) as response, archive.open("xb") as target:
            shutil.copyfileobj(response, target)
    expected = {"Renipress", "EdadMeses", "Peso", "Talla", "Sexo", "Dx_TE"}
    with archive.open("rb") as source:
        digest = hashlib.sha256()
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
        sha = digest.hexdigest()
    log(modo="zip_validado" if args.zip else "automatico", ficha=args.ficha,
        zip=str(archive), sha256=sha, bytes=archive.stat().st_size)
    stage = args.work / "pt"
    stage.mkdir()
    with ZipFile(archive) as zipped:
        broken = zipped.testzip()
        if broken:
            raise ValueError(f"Error CRC en {broken}")
        members = [m for m in zipped.infolist() if
                   "Pt" in PurePosixPath(m.filename).parts and m.filename.lower().endswith(".csv")]
        if not members or any("2026" not in m.filename for m in members):
            raise ValueError("El ZIP no contiene la sección Pt del período esperado")
        names = set()
        for member in sorted(members, key=lambda m: m.filename):
            name = PurePosixPath(member.filename).name
            if name in names:
                raise ValueError(f"Nombre Pt duplicado: {name}")
            names.add(name)
            with zipped.open(member) as source, (stage / name).open("xb") as target:
                shutil.copyfileobj(source, target)
            with (stage / name).open(encoding="utf-8-sig", newline="") as source:
                reader = csv.reader(source)
                header = next(reader)
                if not expected.issubset(header):
                    raise ValueError(f"Encabezado incompatible: {name}")
                rows = sum(1 for row in reader if row)
            log(miembro=member.filename, archivo=name, filas=rows, bytes=member.file_size)
        log(miembros_pt=len(members))


if __name__ == "__main__":
    main()
