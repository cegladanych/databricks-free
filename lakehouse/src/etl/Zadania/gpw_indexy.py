# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "yfinance",
# ]
# ///
# MAGIC %pip install yfinance

# COMMAND ----------

gpw_indeksy = {
    "WIG20": {
        "ALR.WA": "Alior Bank",
        "ALE.WA": "Allegro",
        "BDX.WA": "Budimex",
        "CDR.WA": "CD Projekt",
        "DNP.WA": "Dino Polska",
        "EBS.VI": "Erste Group Bank",
        "KTY.WA": "Grupa Kęty",
        "KGH.WA": "KGHM Polska Miedź",
        "KRU.WA": "KRUK",
        "LPP.WA": "LPP",
        "MBK.WA": "mBank",
        "MDV.WA": "Modivo",
        "PEO.WA": "Bank Pekao",
        "PCO.WA": "Pepco Group",
        "PGE.WA": "PGE Polska Grupa Energetyczna",
        "PKN.WA": "ORLEN",
        "PKO.WA": "PKO Bank Polski",
        "PZU.WA": "PZU",
        "TPE.WA": "Tauron Polska Energia",
        "ZAB.WA": "Żabka Group",
    },
    "mWIG40": {
        "ABE.WA": "AB",
        "EAT.WA": "AmRest Holdings",
        "ASB.WA": "ASBISc Enterprises",
        "ACP.WA": "Asseco Poland",
        "ASE.WA": "Asseco South Eastern Europe",
        "APR.WA": "Auto Partner",
        "BFT.WA": "Benefit Systems",
        "BNP.WA": "BNP Paribas Bank Polska",
        "CRI.WA": "Creotech Instruments",
        "CBF.WA": "cyber_Folks",
        "CPS.WA": "Cyfrowy Polsat",
        "DVL.WA": "Develia",
        "DIA.WA": "Diagnostyka",
        "DOM.WA": "Dom Development",
        "ENA.WA": "Enea",
        "GPW.WA": "Giełda Papierów Wartościowych w Warszawie",
        "ATT.WA": "Grupa Azoty",
        "GPP.WA": "Grupa Pracuj",
        "BHW.WA": "Bank Handlowy w Warszawie",
        "ING.WA": "ING Bank Śląski",
        "CAR.WA": "Inter Cars",
        "JSW.WA": "Jastrzębska Spółka Węglowa",
        "LBW.WA": "Lubawa",
        "MIL.WA": "Bank Millennium",
        "MRB.WA": "Mirbud",
        "MBR.WA": "Mo-BRUK",
        "MUR.WA": "Murapol",
        "NEU.WA": "Neuca",
        "NWG.WA": "Newag",
        "OPL.WA": "Orange Polska",
        "PEP.WA": "Polenergia",
        "PXM.WA": "Polimex Mostostal",
        "RBW.WA": "Rainbow Tours",
        "SNT.WA": "Synektik",
        "TXT.WA": "Text",
        "TEN.WA": "Ten Square Games",
        "VRC.WA": "Vercom",
        "VOX.WA": "Voxel",
        "WPL.WA": "Wirtualna Polska Holding",
        "XTB.WA": "XTB",
    },
    "sWIG80": {
        "11B.WA": "11 bit studios",
        "AGO.WA": "Agora",
        "AMB.WA": "Ambra",
        "AMC.WA": "Amica",
        "ANR.WA": "Answear.com",
        "APT.WA": "Apator",
        "ARH.WA": "Archicom",
        "ATC.WA": "Arctic Paper",
        "ARL.WA": "Arlen",
        "ABS.WA": "Asseco Business Solutions",
        "AST.WA": "Astarta Holding",
        "1AT.WA": "Atal",
        "ATR.WA": "Atrem",
        "BCX.WA": "Bioceltix",
        "BIO.WA": "Bioton",
        "BLO.WA": "Bloober Team",
        "LWB.WA": "Lubelski Węgiel Bogdanka",
        "BRS.WA": "Boryszew",
        "BOS.WA": "Bank Ochrony Środowiska",
        "BMC.WA": "Bumech",
        "CTX.WA": "Captor Therapeutics",
        "CIG.WA": "CI Games",
        "CLN.WA": "Celon Pharma",
        "COG.WA": "Cognor Holding",
        "CMP.WA": "Comp",
        "CRJ.WA": "Creepy Jar",
        "CRQ.WA": "Cyber_Folks Quantum",
        "DAD.WA": "Dadelo",
        "DAT.WA": "DataWalk",
        "DCR.WA": "Decora",
        "DIG.WA": "Digital Network",
        "ECH.WA": "Echo Investment",
        "ELT.WA": "Elektrotim",
        "ENT.WA": "Enter Air",
        "EUR.WA": "Eurocash",
        "FRO.WA": "Ferro",
        "FTE.WA": "Fabryki Mebli Forte",
        "GRX.WA": "GreenX Metals",
        "HUG.WA": "Huuuge",
        "IMC.WA": "IMC",
        "KGN.WA": "Zespół Elektrociepłowni Wrocławskich Kogeneracja",
        "MCI.WA": "MCI Capital",
        "MDG.WA": "Medicalgorithmics",
        "ICE.WA": "Medinice",
        "MNC.WA": "Mennica Polska",
        "MRC.WA": "Mercator Medical",
        "MLG.WA": "MLP Group",
        "MSZ.WA": "Mostostal Zabrze",
        "GNS.WA": "Grupa Niewiadów",
        "OND.WA": "Onde",
        "OPN.WA": "Oponeo.pl",
        "PCR.WA": "PCC Rokita",
        "PLW.WA": "PlayWay",
        "QRS.WA": "Quercus TFI",
        "REX.WA": "Rex",
        "ROB.WA": "Robyg",
        "RVU.WA": "Ryvu Therapeutics",
        "SNK.WA": "Sanok Rubber Company",
        "SCW.WA": "Scanway",
        "SCP.WA": "Scope Fluidics",
        "SEL.WA": "Selena FM",
        "SLV.WA": "Selvita",
        "SKA.WA": "Fabryka Farb i Lakierów Śnieżka",
        "SVE.WA": "Saint-Gobain / Sntverse",
        "STX.WA": "Stalexport Autostrady",
        "STP.WA": "Stalprodukt",
        "SGN.WA": "Sygnity",
        "S2B.WA": "Synthaverse",
        "TAR.WA": "Tarczyński",
        "TOR.WA": "Torpol",
        "TOA.WA": "Toya",
        "UNI.WA": "Unibep",
    },
}

# COMMAND ----------

# DBTITLE 1,import pandas as pd
import pandas as pd
import yfinance as yf

# Spłaszczenie słownika do mapy ticker -> (nazwa, indeks)
mapa_spolek = {
    ticker: (nazwa, indeks)
    for indeks, spolki in gpw_indeksy.items()
    for ticker, nazwa in spolki.items()
}

wszystkie_tickery = list(mapa_spolek.keys())

# Pobieranie paczką (threads=True przyspiesza, ignore_tz=True ujednolica daty między .WA a .VI)
raw = yf.download(
    wszystkie_tickery,
    period="5d",
    interval="1d",
    group_by="ticker",
    threads=True,
    ignore_tz=True,
    progress=False,
)

# Sprawdzamy, które tickery faktycznie zostały pobrane (eliminuje KeyError)
pobrane_tickery = (
    set(raw.columns.get_level_values(0))
    if isinstance(raw.columns, pd.MultiIndex)
    else set(wszystkie_tickery)
)

wiersze = []
brakujace = []

for ticker in wszystkie_tickery:
  if ticker not in pobrane_tickery:
    brakujace.append(ticker)
    continue

  df_t = raw[ticker].dropna(subset=["Close"]).reset_index()
  if len(df_t) < 2:
    brakujace.append(ticker)
    continue

  df_t["Zmiana_%"] = df_t["Close"].pct_change() * 100
  ostatni = df_t.iloc[-1]
  nazwa, indeks = mapa_spolek[ticker]

  wiersze.append({
      "Symbol": ticker.split(".")[0],
      "Nazwa": nazwa,
      "Indeks": indeks,
      "Kurs_Otwarcia": round(ostatni["Open"], 2),
      "Max": round(ostatni["High"], 2),
      "Min": round(ostatni["Low"], 2),
      "Kurs_Zamknięcia": round(ostatni["Close"], 2),
      "Zmiana": round(ostatni["Zmiana_%"], 2),
      "Wolumen": int(ostatni["Volume"]),
      "Data": ostatni["Date"].strftime("%Y-%m-%d"),
  })

wynik = (
    pd.DataFrame(wiersze)
    .reset_index(drop=True)
)
print(wynik)
