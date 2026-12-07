# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Landing — Extração Paginada da API FRED
# MAGIC
# MAGIC Responsabilidades deste notebook:
# MAGIC 1. Ler a chave da API FRED via **Databricks Secrets** (`dbutils.secrets.get`), sem jamais expô-la em código, logs ou arquivos.
# MAGIC 2. Buscar metadados (`/fred/series`) e observações paginadas (`/fred/series/observations`) para o `series_id` informado.
# MAGIC 3. Gravar os payloads JSON brutos + `manifest.json` no Volume `/Volumes/{catalog}/bronze/landing/fred/{series_id}/extract_date={YYYY-MM-DD}/` de forma **idempotente**.
# MAGIC 4. Conferir a quantidade total informada pela API (`count`) contra o total efetivamente gravado e lido de volta do Volume.

# COMMAND ----------

from datetime import datetime, timezone
import json
from pathlib import Path
import re
import time

import requests

dbutils.widgets.text("catalog", "fred_macro", "Catálogo no Unity Catalog")
dbutils.widgets.text("series_id", "DEXBZUS", "Código da série FRED (fatia)")
dbutils.widgets.text("secret_scope", "fred_secrets", "Databricks Secret Scope")
dbutils.widgets.text("secret_key", "api_key", "Nome do Secret com a API key")
dbutils.widgets.text("page_limit", "5000", "Limite por página (máx. FRED: 100000)")

catalog = dbutils.widgets.get("catalog").strip()
series_id = dbutils.widgets.get("series_id").strip().upper()
secret_scope = dbutils.widgets.get("secret_scope").strip()
secret_key = dbutils.widgets.get("secret_key").strip()
page_limit = int(dbutils.widgets.get("page_limit").strip())

if not re.fullmatch(r"[a-zA-Z0-9_]+", catalog):
    raise ValueError(f"Catálogo inválido: '{catalog}'")
if not re.fullmatch(r"[A-Z0-9_]+", series_id):
    raise ValueError(f"series_id inválido: '{series_id}'")
if not (1 <= page_limit <= 100000):
    raise ValueError("page_limit deve estar entre 1 e 100000 (limite oficial do FRED).")

api_key = dbutils.secrets.get(scope=secret_scope, key=secret_key)
if not api_key or not api_key.strip():
    raise ValueError(f"Secret vazio em scope='{secret_scope}', key='{secret_key}'.")

# COMMAND ----------

BASE_URL = "https://api.stlouisfed.org/fred"
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def sanitize_error_text(text: str, secret_value: str) -> str:
    """Garante que a chave da API nunca apareça em mensagens de erro ou logs."""
    cleaned = str(text)
    if secret_value:
        cleaned = cleaned.replace(secret_value, "***REDACTED***")
    cleaned = re.sub(r"(api_key=)[^&\s]+", r"\1***REDACTED***", cleaned)
    return cleaned


def fetch_fred_json(
    session: requests.Session,
    endpoint: str,
    params: dict,
    secret_value: str,
    max_attempts: int = 4,
) -> dict:
    """Executa GET na API FRED com retry/backoff exponencial e timeout explícito."""
    url = f"{BASE_URL}/{endpoint.lstrip('/')}"
    request_params = {**params, "api_key": secret_value, "file_type": "json"}

    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = session.get(url, params=request_params, timeout=30)
            if response.status_code == 200:
                return response.json()

            if response.status_code in RETRYABLE_STATUS_CODES and attempt < max_attempts:
                wait_seconds = 2 ** attempt
                print(
                    f"Aviso HTTP {response.status_code} em {endpoint} "
                    f"(tentativa {attempt}/{max_attempts}). Aguardando {wait_seconds}s..."
                )
                time.sleep(wait_seconds)
                continue

            safe_body = sanitize_error_text(response.text[:500], secret_value)
            raise RuntimeError(
                f"Erro HTTP {response.status_code} ao consultar '{endpoint}': {safe_body}"
            )
        except requests.RequestException as exc:
            last_error = exc
            if attempt < max_attempts:
                wait_seconds = 2 ** attempt
                print(
                    f"Falha de rede em {endpoint} (tentativa {attempt}/{max_attempts}): "
                    f"{sanitize_error_text(str(exc), secret_value)}. Aguardando {wait_seconds}s..."
                )
                time.sleep(wait_seconds)
                continue
            raise RuntimeError(
                f"Falha definitiva ao consultar '{endpoint}': "
                f"{sanitize_error_text(str(exc), secret_value)}"
            ) from None

    raise RuntimeError(
        f"Falha após {max_attempts} tentativas em '{endpoint}': "
        f"{sanitize_error_text(str(last_error), secret_value)}"
    )

# COMMAND ----------

now_utc = datetime.now(timezone.utc)
extract_date = now_utc.strftime("%Y-%m-%d")
extracted_at_utc = now_utc.isoformat()

landing_dir = Path(
    f"/Volumes/{catalog}/bronze/landing/fred/{series_id}/extract_date={extract_date}"
)
landing_dir.mkdir(parents=True, exist_ok=True)

# Idempotência na pasta do dia: limpa arquivos JSON anteriores desta partição antes de regravar.
for existing_json in landing_dir.glob("*.json"):
    existing_json.unlink()

with requests.Session() as session:
    series_payload = fetch_fred_json(
        session=session,
        endpoint="series",
        params={"series_id": series_id},
        secret_value=api_key,
    )

    series_list = series_payload.get("seriess", [])
    if not series_list:
        raise ValueError(f"Série '{series_id}' não encontrada na API FRED.")
    series_meta = series_list[0]

    metadata_file = landing_dir / "metadata.json"
    metadata_file.write_text(
        json.dumps(series_payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    offset = 0
    page_number = 0
    api_reported_count = None
    total_written_in_memory = 0
    page_files = []

    while True:
        page_number += 1
        obs_payload = fetch_fred_json(
            session=session,
            endpoint="series/observations",
            params={
                "series_id": series_id,
                "limit": page_limit,
                "offset": offset,
                "sort_order": "asc",
            },
            secret_value=api_key,
        )

        if api_reported_count is None:
            api_reported_count = int(obs_payload.get("count", 0))

        observations = obs_payload.get("observations", [])
        if not observations:
            if page_number == 1 and api_reported_count == 0:
                page_file = landing_dir / f"observations_page_{page_number:03d}.json"
                page_file.write_text(
                    json.dumps(obs_payload, ensure_ascii=False),
                    encoding="utf-8",
                )
                page_files.append(page_file.name)
            break

        page_file = landing_dir / f"observations_page_{page_number:03d}.json"
        page_file.write_text(
            json.dumps(obs_payload, ensure_ascii=False),
            encoding="utf-8",
        )
        page_files.append(page_file.name)
        total_written_in_memory += len(observations)
        offset += len(observations)

        if offset >= api_reported_count:
            break

# COMMAND ----------

# Conferência obrigatória contra o Volume em disco (relê os arquivos gravados)
disk_verified_count = 0
for page_name in sorted(page_files):
    saved_payload = json.loads((landing_dir / page_name).read_text(encoding="utf-8"))
    disk_verified_count += len(saved_payload.get("observations", []))

assert disk_verified_count == api_reported_count, (
    f"Divergência Landing vs API para {series_id}: "
    f"API informou count={api_reported_count}, mas o Volume contém {disk_verified_count}."
)

manifest = {
    "series_id": series_id,
    "series_title": series_meta.get("title"),
    "series_units": series_meta.get("units"),
    "series_frequency": series_meta.get("frequency"),
    "series_last_updated": series_meta.get("last_updated"),
    "observation_start": series_meta.get("observation_start"),
    "observation_end": series_meta.get("observation_end"),
    "extract_date": extract_date,
    "extracted_at_utc": extracted_at_utc,
    "page_limit": page_limit,
    "pages_written": len(page_files),
    "page_files": sorted(page_files),
    "api_reported_count": api_reported_count,
    "disk_verified_count": disk_verified_count,
    "reconciliation_status": "OK",
}

manifest_file = landing_dir / "manifest.json"
manifest_file.write_text(
    json.dumps(manifest, ensure_ascii=False, indent=2),
    encoding="utf-8",
)

print(
    f"[OK] Landing {series_id}: API count={api_reported_count} | "
    f"Disco verificado={disk_verified_count} | Páginas={len(page_files)} | "
    f"Pasta={landing_dir}"
)
display(spark.createDataFrame([manifest]))
