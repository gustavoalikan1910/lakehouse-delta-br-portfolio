"""Coleta uma competência do ranking mensal público do Autoo em JSON."""

import argparse
import hashlib
import json
import os
import re
import subprocess
from html.parser import HTMLParser
from pathlib import Path
from urllib.request import urlopen


MONTHS = "janeiro fevereiro março abril maio junho julho agosto setembro outubro novembro dezembro".split()
BASE_URL = "https://www.autoo.com.br/emplacamentos/veiculos-mais-vendidos"
MONTH_SELECTOR = "https://www.autoo.com.br/selecionarMesrank.asp"


def download_with_curl(url):
    return subprocess.run(
        ["curl", "--fail", "--silent", "--show-error", "--location", "--max-time", "30", url],
        check=True, stdout=subprocess.PIPE,
    ).stdout


def month_is_listed(selector, year, month):
    options = re.findall(rb'<option\b[^>]*\bvalue=["\'](\d{2}/\d{4})["\']', selector, re.I)
    if not options or any(not value.endswith(f"/{year}".encode("ascii")) for value in options):
        raise ValueError("Seletor de competências do Autoo retornou um ano inesperado ou vazio.")
    return f"{month:02d}/{year}".encode("ascii") in options


class RankingTable(HTMLParser):
    def __init__(self):
        super().__init__()
        self.active = False
        self.rows = []
        self.row = None
        self.cell = None

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            self.active = dict(attrs).get("id") == "example"
        elif self.active and tag == "tr":
            self.row = []
        elif self.row is not None and tag in {"th", "td"}:
            self.cell = []

    def handle_data(self, data):
        if self.cell is not None:
            self.cell.append(data)

    def handle_endtag(self, tag):
        if self.cell is not None and tag in {"th", "td"}:
            self.row.append(" ".join("".join(self.cell).split()))
            self.cell = None
        elif tag == "tr" and self.row is not None:
            if self.row:
                self.rows.append(self.row)
            self.row = None
        elif tag == "table":
            self.active = False


def parse_ranking(html, year, month):
    table = RankingTable()
    table.feed(html)
    expected = ["Pos.", "Veículo", "Categoria", f"{MONTHS[month - 1]}/{year}"]
    if not table.rows or table.rows[0][:4] != expected:
        raise ValueError("Cabeçalho do ranking incompatível com a competência solicitada.")

    records = []
    for row in table.rows[1:]:
        if len(row) != len(table.rows[0]):
            raise ValueError(f"Número de colunas inesperado: {row!r}")
        rank, model, category, units = row[:4]
        if not re.fullmatch(r"[0-9]+[º°]?", rank) or not model:
            raise ValueError(f"Linha de ranking inválida: {row!r}")
        if not re.fullmatch(r"(?:[0-9]+|[0-9]{1,3}(?:\.[0-9]{3})+)", units):
            raise ValueError(f"Quantidade de emplacamentos inválida: {units!r}")
        records.append({
            "position": int(rank.rstrip("º°")),
            "model": model,
            "category": category or None,
            "registrations": int(units.replace(".", "")),
        })
    if not records or len({record["model"] for record in records}) != len(records):
        raise ValueError("Ranking vazio ou com modelos repetidos.")
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True, help="Competência no formato AAAA-MM.")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--html-file", type=Path, help="HTML da página mensal salvo localmente.")
    parser.add_argument("--publish", action="store_true", help="Publica o ranking no MinIO.")
    parser.add_argument("--if-unlisted-skip", action="store_true", help="Aguarda a publicação do mês corrente.")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", args.month):
        parser.error("--month deve seguir o formato AAAA-MM")
    year, month = map(int, args.month.split("-"))
    if args.if_unlisted_skip:
        selector = download_with_curl(f"{MONTH_SELECTOR}?ano={year}")
        if not month_is_listed(selector, year, month):
            print(f"Competência {args.month} ainda não listada pelo Autoo.")
            return
    url = f"{BASE_URL}/{month:02d}/{year}/"
    encoding = None
    if args.html_file:
        content = args.html_file.read_bytes()
    elif args.publish:
        content = download_with_curl(url)
    else:
        with urlopen(url, timeout=30) as response:
            content = response.read()
            encoding = response.headers.get_content_charset()
    if not encoding:
        charset = re.search(rb'<meta[^>]+charset\s*=\s*["\']?([\w-]+)', content, re.I)
        encoding = charset[1].decode("ascii") if charset else "utf-8"
    records = parse_ranking(content.decode(encoding), year, month)

    if args.publish:
        publish_ranking(args.output_dir, args.month, url, records)
        return

    path = args.output_dir / f"reference_month={args.month}" / "ranking.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps({"reference_month": args.month, "source_url": url, "records": records},
                   ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)
    print(f"{len(records)} modelos coletados em {path}")


def publish_ranking(output_dir, month, url, records):
    import boto3

    from ingestion.settings import MinioSettings

    settings = MinioSettings.from_env()
    bucket = os.environ["MINIO_TARGET_BUCKET"]
    rows = [dict(record, reference_month=month, source_url=url) for record in records]
    payload = (json.dumps(rows, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
    digest = hashlib.sha256(payload).hexdigest()
    relative = Path("autoo_emplacamentos") / f"reference_month={month}" / f"{digest}.json"
    path = output_dir / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_bytes(payload)
    temporary.replace(path)

    client = boto3.client(
        "s3", endpoint_url=settings.endpoint, aws_access_key_id=settings.access_key,
        aws_secret_access_key=settings.secret_key, region_name="us-east-1",
    )
    key = settings.landing_prefix + relative.as_posix()
    client.upload_file(str(path), bucket, key, ExtraArgs={
        "ContentType": "application/json", "Metadata": {"sha256": digest},
    })
    if client.head_object(Bucket=bucket, Key=key).get("Metadata", {}).get("sha256") != digest:
        raise RuntimeError("Checksum do ranking publicado no MinIO não confere.")
    print(f"{len(records)} modelos publicados em s3://{bucket}/{key}")


if __name__ == "__main__":
    main()
