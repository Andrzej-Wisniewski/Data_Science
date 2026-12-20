import os, gc, sys, psutil, json, uuid
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

wyniki_benchmarku = []

def stan_pamieci(etykieta=""):
    rss = psutil.Process(os.getpid()).memory_info().rss / (1024 ** 2)
    tag = f"[{etykieta}] " if etykieta else ""
    print(f"{tag}RAM: {rss:,.1f} MB")
    return rss

def pomiar_ram_i_rozmiar(df=None, sciezka_pliku=None, etykieta=""):
    rss = stan_pamieci(etykieta)
    if df is not None:
        print(f"DF: {df.memory_usage(deep=True).sum() / (1024 ** 2):,.1f} MB | {df.shape}")
    if sciezka_pliku and os.path.exists(sciezka_pliku):
        print(f"Plik: {os.path.getsize(sciezka_pliku) / (1024 ** 2):,.2f} MB")
    return rss

def weryfikuj_parquet(sciezka_parquet):
    if not os.path.exists(sciezka_parquet):
        print(f"Brak pliku: {sciezka_parquet}")
        return False
    meta = pq.read_metadata(sciezka_parquet)
    schema = pq.read_schema(sciezka_parquet)
    rozmiar = os.path.getsize(sciezka_parquet) / (1024 ** 2)
    print(f"{sciezka_parquet} | {rozmiar:,.2f} MB | {meta.num_rows:,} wierszy | {meta.num_columns} kol.")
    for f in schema:
        print(f"  - {f.name}: {f.type}")
    return True

def zarejestruj_wynik(silnik, zadanie, czas_s, rss_mb, rozmiar_dysku_mb=None, uwagi=""):
    rekord = {
        "silnik": silnik,
        "zadanie": zadanie,
        "czas_s": round(float(czas_s), 3),
        "rss_mb": round(float(rss_mb), 1),
        "rozmiar_dysku_mb": round(float(rozmiar_dysku_mb), 2) if rozmiar_dysku_mb is not None else np.nan,
        "uwagi": uwagi,
    }
    wyniki_benchmarku.append(rekord)
    return rekord

def zapisz_wyniki_csv(sciezka="wyniki/benchmark.csv"):
    os.makedirs(os.path.dirname(sciezka), exist_ok=True)
    df = tabela_wynikow()
    istnieje = os.path.exists(sciezka)
    df.to_csv(sciezka, mode="a", header=not istnieje, index=False)

def zapisz_wyniki_jsonl(sciezka="wyniki/pandas.jsonl", run_id=None):
    os.makedirs(os.path.dirname(sciezka), exist_ok=True)
    run_id = run_id or uuid.uuid4().hex[:8]
    ts = datetime.now(timezone.utc).isoformat()
    with open(sciezka, "a", encoding="utf-8") as f:
        for r in wyniki_benchmarku:
            rekord = {**r, "run_id": run_id, "timestamp": ts}
            f.write(json.dumps(rekord, ensure_ascii=False) + "\n")
            
def tabela_wynikow():
    cols = ["silnik", "zadanie", "czas_s", "rss_mb", "rozmiar_dysku_mb", "uwagi"]
    return pd.DataFrame(wyniki_benchmarku, columns=cols) if wyniki_benchmarku else pd.DataFrame(columns=cols)

def reset_pamieci(*nazwy_zmiennych, spark=None, duck_con=None, etykieta="Reset RAM"):
    przed = stan_pamieci(f"{etykieta} przed")

    if spark is not None:
        try:
            spark.stop()
        except Exception as e:
            print("Spark stop:", e)
    if duck_con is not None:
        try:
            duck_con.close()
        except Exception as e:
            print("DuckDB close:", e)

    ns = sys._getframe(1).f_globals
    usuniete = [n for n in nazwy_zmiennych if n in ns]
    for n in usuniete:
        del ns[n]
    if usuniete:
        print("Usunięto:", ", ".join(usuniete))

    ip = ns.get("get_ipython")
    shell = ip() if callable(ip) else None
    if shell is not None and hasattr(shell, "user_ns"):
        for k in ("_", "__", "___"):
            if k in shell.user_ns:
                shell.user_ns[k] = ""
        out = shell.user_ns.get("Out")
        if isinstance(out, dict):
            out.clear()

    gc.collect()
    po = stan_pamieci(f"{etykieta} po")
    print(f"Róznica RAM: {po - przed:+.1f} MB")
    return po