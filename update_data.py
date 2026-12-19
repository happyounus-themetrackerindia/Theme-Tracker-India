import io
import json
import os
import re
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import pandas as pd
import requests
import yfinance as yf

IST = timezone(timedelta(hours=5, minutes=30))
DATA_DIR = "data"
HISTORY_FILE = os.path.join(DATA_DIR, "history.json")
SYMBOLS_CACHE_FILE = os.path.join(DATA_DIR, "symbols_cache.json")
PROFILES_CACHE_FILE = os.path.join(DATA_DIR, "india_profiles_cache.json")
OUTPUT_FILE = os.path.join(DATA_DIR, "market_data.json")
THEMES_FILE = "themes.csv"

INCLUDE_ALL_NSE_EQUITIES = True
MAX_NEW_PROFILES_PER_RUN = 900
MAX_LLM_BATCHES_PER_RUN = 18

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "*/*",
}

WIKI_HEADERS = {
    "User-Agent": "IndiaThemeTrackerBot/1.0 (https://github.com/; market-research)",
    "Accept": "application/json",
}

THEME_ALIAS_MAP = {
    "Education & Digital Learning": "Education & EdTech",
}

YF_INDUSTRY_MAP = {
    "education-training-services": ("Education & EdTech", "EdTech & Test Prep Platforms"),
    "publishing": ("Education & EdTech", "Corporate Skilling Schools & Publishing"),
    "semiconductors": ("Semiconductors & Electronics", "OSAT & Chip Packaging"),
    "semiconductor-equipment-materials": ("Semiconductors & Electronics", "OSAT & Chip Packaging"),
    "electronic-components": ("Semiconductors & Electronics", "EMS & Contract Manufacturing"),
    "consumer-electronics": ("Semiconductors & Electronics", "EMS & Contract Manufacturing"),
    "scientific-technical-instruments": ("Semiconductors & Electronics", "Semiconductor Design & Embedded IP"),
    "computer-hardware": ("AI Cloud & Data Centers", "AI Servers & Cloud Infra"),
    "software-infrastructure": ("AI Cloud & Data Centers", "AI Servers & Cloud Infra"),
    "software-application": ("AI Cloud & Data Centers", "Digital Platforms & Enterprise SaaS"),
    "internet-content-information": ("Consumer Internet & QSR", "Quick Commerce & Consumer Tech"),
    "internet-retail": ("Consumer Internet & QSR", "Quick Commerce & Consumer Tech"),
    "aerospace-defense": ("India Defence & SpaceTech", "Aerospace & Defence Electronics"),
    "electrical-equipment-parts": ("Power Grid & Smart Meters", "Transformers & HV T&D"),
    "utilities-regulated-electric": ("Power Grid & Smart Meters", "Power Generation & Utilities"),
    "utilities-independent-power-producers": ("Power Grid & Smart Meters", "Power Generation & Utilities"),
    "utilities-diversified": ("Power Grid & Smart Meters", "Power Generation & Utilities"),
    "utilities-regulated-gas": ("Oil Gas & Petrochemicals", "Gas Transmission & City Gas"),
    "utilities-renewable": ("Renewables & Clean Energy", "Solar Pumps & EPC"),
    "solar": ("Renewables & Clean Energy", "Solar Modules Cells & Glass"),
    "auto-manufacturers": ("EV & Auto Ecosystem", "Passenger & 2W OEMs"),
    "auto-parts": ("EV & Auto Ecosystem", "EV Batteries & Auto Components"),
    "auto-truck-dealerships": ("EV & Auto Ecosystem", "Commercial Vehicles & Tractors"),
    "recreational-vehicles": ("EV & Auto Ecosystem", "Passenger & 2W OEMs"),
    "information-technology-services": ("IT Services & ER&D", "Mid-Cap IT & ER&D"),
    "consulting-services": ("IT Services & ER&D", "Mid-Cap IT & ER&D"),
    "biotechnology": ("Pharma & Life Sciences", "CDMO CRAMS & APIs"),
    "drug-manufacturers-general": ("Pharma & Life Sciences", "Large-Cap Formulations"),
    "drug-manufacturers-specialty-generic": ("Pharma & Life Sciences", "Specialty & Domestic Pharma"),
    "medical-care-facilities": ("Hospitals & Diagnostics", "Multi-Specialty Hospital Chains"),
    "diagnostics-research": ("Hospitals & Diagnostics", "Diagnostic Labs & MedTech"),
    "medical-devices": ("Hospitals & Diagnostics", "Diagnostic Labs & MedTech"),
    "medical-instruments-supplies": ("Hospitals & Diagnostics", "Diagnostic Labs & MedTech"),
    "medical-distribution": ("Pharma & Life Sciences", "Specialty & Domestic Pharma"),
    "health-information-services": ("Hospitals & Diagnostics", "Diagnostic Labs & MedTech"),
    "banks-regional": ("Banking", "Regional & Mid Private Banks"),
    "banks-diversified": ("Banking", "Large Private Banks"),
    "credit-services": ("Fintech & Digital Payments", "Digital Payments & Merchant Tech"),
    "mortgage-finance": ("NBFCs & Microfinance", "Gold & Housing Finance"),
    "financial-conglomerates": ("NBFCs & Microfinance", "Consumer & Diversified NBFCs"),
    "capital-markets": ("Capital Markets & WealthTech", "Brokers AMCs & Wealth Managers"),
    "asset-management": ("Capital Markets & WealthTech", "Brokers AMCs & Wealth Managers"),
    "financial-data-stock-exchanges": ("Capital Markets & WealthTech", "Exchanges & Depositories"),
    "insurance-life": ("Insurance", "Life Insurance"),
    "insurance-property-casualty": ("Insurance", "General & Health Insurance"),
    "insurance-diversified": ("Insurance", "General & Health Insurance"),
    "insurance-specialty": ("Insurance", "General & Health Insurance"),
    "insurance-reinsurance": ("Insurance", "General & Health Insurance"),
    "insurance-brokers": ("Fintech & Digital Payments", "InsurTech LendingTech & Wealth Infra"),
    "healthcare-plans": ("Insurance", "General & Health Insurance"),
    "specialty-chemicals": ("Chemicals & Agrochemicals", "Specialty & Fluorochemicals"),
    "chemicals": ("Chemicals & Agrochemicals", "Specialty & Fluorochemicals"),
    "agricultural-inputs": ("Agri-Inputs Seeds & Aquaculture", "Agrochemicals Seeds & Fertilizers"),
    "farm-products": ("Agri-Inputs Seeds & Aquaculture", "Aquaculture Poultry & Agri-Processing"),
    "steel": ("Metals Mining & Pipes", "Ferrous Steel"),
    "aluminum": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "copper": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "other-industrial-metals-mining": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "gold": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "silver": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "other-precious-metals-mining": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "thermal-coal": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "coking-coal": ("Metals Mining & Pipes", "Non-Ferrous & Mining"),
    "oil-gas-integrated": ("Oil Gas & Petrochemicals", "Upstream & Refining"),
    "oil-gas-e-p": ("Oil Gas & Petrochemicals", "Upstream & Refining"),
    "oil-gas-refining-marketing": ("Oil Gas & Petrochemicals", "Upstream & Refining"),
    "oil-gas-midstream": ("Oil Gas & Petrochemicals", "Gas Transmission & City Gas"),
    "oil-gas-equipment-services": ("Oil Gas & Petrochemicals", "Upstream & Refining"),
    "oil-gas-drilling": ("Oil Gas & Petrochemicals", "Upstream & Refining"),
    "engineering-construction": ("Infrastructure & EPC", "Heavy EPC & Civil Engineering"),
    "real-estate-development": ("Real Estate & REITs", "Residential & Commercial Developers"),
    "real-estate-services": ("Real Estate & REITs", "Residential & Commercial Developers"),
    "reit-office": ("Real Estate & REITs", "Listed REITs"),
    "reit-industrial": ("Real Estate & REITs", "Listed REITs"),
    "reit-retail": ("Real Estate & REITs", "Listed REITs"),
    "reit-diversified": ("Real Estate & REITs", "Listed REITs"),
    "building-materials": ("Cement & Building Materials", "Cement Manufacturers"),
    "building-products-equipment": ("Paints Tiles & Home Decor", "Tiles Sanitaryware & Wood Panels"),
    "apparel-retail": ("Consumer Discretionary & Retail", "Apparel & Value Retail"),
    "department-stores": ("Consumer Discretionary & Retail", "Apparel & Value Retail"),
    "discount-stores": ("Consumer Discretionary & Retail", "Apparel & Value Retail"),
    "specialty-retail": ("Consumer Discretionary & Retail", "Apparel & Value Retail"),
    "luxury-goods": ("Consumer Discretionary & Retail", "Jewellery & Luxury"),
    "footwear-accessories": ("Consumer Discretionary & Retail", "Footwear & Luggage"),
    "furnishings-fixtures-appliances": ("Consumer Discretionary & Retail", "Home Appliances & FMEG"),
    "home-improvement-retail": ("Paints Tiles & Home Decor", "Tiles Sanitaryware & Wood Panels"),
    "restaurants": ("Consumer Internet & QSR", "Quick Service Restaurants"),
    "household-personal-products": ("FMCG Staples & Beverages", "Personal Care & Staples"),
    "packaged-foods": ("FMCG Staples & Beverages", "Packaged Foods & Dairy"),
    "confectioners": ("FMCG Staples & Beverages", "Packaged Foods & Dairy"),
    "grocery-stores": ("Consumer Discretionary & Retail", "Apparel & Value Retail"),
    "beverages-non-alcoholic": ("FMCG Staples & Beverages", "Packaged Foods & Dairy"),
    "beverages-brewers": ("FMCG Staples & Beverages", "Alcoholic Beverages"),
    "beverages-wineries-distilleries": ("FMCG Staples & Beverages", "Alcoholic Beverages"),
    "tobacco": ("FMCG Staples & Beverages", "Personal Care & Staples"),
    "lodging": ("Hotels Aviation & Tourism", "Hotels & Hospitality"),
    "resorts-casinos": ("Hotels Aviation & Tourism", "Hotels & Hospitality"),
    "airlines": ("Hotels Aviation & Tourism", "Aviation Airports & Travel Tech"),
    "travel-services": ("Hotels Aviation & Tourism", "Aviation Airports & Travel Tech"),
    "marine-shipping": ("Logistics Ports & Shipping", "Ports & Maritime"),
    "railroads": ("Logistics Ports & Shipping", "Rail Road & Express Logistics"),
    "integrated-freight-logistics": ("Logistics Ports & Shipping", "Rail Road & Express Logistics"),
    "trucking": ("Logistics Ports & Shipping", "Rail Road & Express Logistics"),
    "telecom-services": ("Telecom & Connectivity", "Telecom Operators & Towers"),
    "communication-equipment": ("Telecom & Connectivity", "Telecom Equipment & Optical Fiber"),
    "apparel-manufacturing": ("Textiles & Apparel", "Apparel & Garment Exporters"),
    "textile-manufacturing": ("Textiles & Apparel", "Home & Technical Textiles"),
    "utilities-regulated-water": ("Water Recycling & ESG", "Water Treatment & Desalination"),
    "pollution-treatment-controls": ("Water Recycling & ESG", "Water Treatment & Desalination"),
    "waste-management": ("Water Recycling & ESG", "Recycling & Waste Management"),
    "broadcasting": ("Media Gaming & Entertainment", "Broadcasters Multiplexes & Music"),
    "entertainment": ("Media Gaming & Entertainment", "Broadcasters Multiplexes & Music"),
    "advertising-agencies": ("Media Gaming & Entertainment", "Gaming & Digital Media"),
    "electronic-gaming-multimedia": ("Media Gaming & Entertainment", "Gaming & Digital Media"),
    "specialty-industrial-machinery": ("Drones Robotics & Automation", "Industrial Automation & Robotics"),
    "farm-heavy-construction-machinery": ("Industrial Engineering & Services", "Industrial Consumables & Pumps"),
    "tools-accessories": ("Industrial Engineering & Services", "Industrial Consumables & Pumps"),
    "packaging-containers": ("Packaging & Paper", "Flexible Packaging & Specialty Films"),
    "paper-paper-products": ("Packaging & Paper", "Paper & Forest Products"),
    "staffing-employment-services": ("Industrial Engineering & Services", "B2B Staffing & Business Services"),
    "specialty-business-services": ("Industrial Engineering & Services", "B2B Staffing & Business Services"),
    "security-protection-services": ("Industrial Engineering & Services", "B2B Staffing & Business Services"),
    "rental-leasing-services": ("Industrial Engineering & Services", "B2B Staffing & Business Services"),
    "personal-services": ("Consumer Discretionary & Retail", "Apparel & Value Retail"),
}

SCORED_SUBTHEMES = [
    {
        "theme": "Cybersecurity & Digital Trust",
        "subtheme": "Cybersecurity Software & Managed Security",
        "allowed_ik": set(),
        "phrases": {
            "cybersecurity": 10, "cyber security": 10, "antivirus": 10, "endpoint security": 10,
            "malware": 9, "ransomware": 9, "threat detection": 9, "vulnerability management": 10,
            "information security": 9, "network security": 9, "cloud security": 9, "seqrite": 10,
            "quick heal": 10, "saksoft": 10, "subex": 9, "fraud management": 9, "penetration testing": 10,
        },
        "threshold": 7,
    },
    {
        "theme": "Cybersecurity & Digital Trust",
        "subtheme": "Digital Identity PKI & e-Governance",
        "allowed_ik": set(),
        "phrases": {
            "digital signature": 10, "certifying authority": 10, "pki": 10, "public key infrastructure": 10,
            "digital trust": 10, "emudhra": 10, "protean": 10, "e-governance": 9, "digital identity": 10,
        },
        "threshold": 7,
    },
    {
        "theme": "Fintech & Digital Payments",
        "subtheme": "Digital Payments & Merchant Tech",
        "allowed_ik": set(),
        "phrases": {
            "digital payment": 10, "upi": 10, "payment gateway": 10, "merchant payment": 10,
            "soundbox": 10, "pos terminal": 10, "fintech": 9, "prepaid card": 9, "spend management": 9,
            "paytm": 10, "mobikwik": 10, "zaggle": 10, "infibeam": 10, "cash management": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Fintech & Digital Payments",
        "subtheme": "InsurTech LendingTech & Wealth Infra",
        "allowed_ik": set(),
        "phrases": {
            "insurtech": 10, "insurance aggregator": 10, "policybazaar": 10, "paisabazaar": 10,
            "registrar and transfer agent": 10, "mutual fund servicing": 10, "digital lending": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Drones Robotics & Automation",
        "subtheme": "Drones & Unmanned Systems",
        "allowed_ik": set(),
        "phrases": {
            "drone": 10, "uav": 10, "unmanned aerial": 10, "counter-drone": 10, "anti-drone": 10,
            "ideaforge": 10, "quadcopter": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Drones Robotics & Automation",
        "subtheme": "Industrial Automation & Robotics",
        "allowed_ik": set(),
        "phrases": {
            "industrial automation": 10, "robotics": 10, "process automation": 9, "control system": 8,
        },
        "threshold": 8,
    },
    {
        "theme": "Education & EdTech",
        "subtheme": "EdTech & Test Prep Platforms",
        "allowed_ik": set(),
        "phrases": {
            "edtech": 10, "test preparation": 10, "competitive exam": 10, "jee": 9, "neet": 9,
            "upsc": 9, "online learning": 9, "e-learning": 10, "digital learning": 9,
            "coaching": 8, "physicswallah": 10, "veranda": 9, "career launcher": 10,
            "student recruitment": 9, "study abroad": 9, "higher education": 8,
        },
        "threshold": 7,
    },
    {
        "theme": "Education & EdTech",
        "subtheme": "Corporate Skilling Schools & Publishing",
        "allowed_ik": set(),
        "phrases": {
            "educational institution": 9, "k-12": 10, "preschool": 10, "school management": 10,
            "vocational training": 9, "corporate training": 9, "skill development": 9,
            "textbook": 9, "educational publishing": 10, "curriculum": 8, "niit": 9, "aptech": 9,
        },
        "threshold": 7,
    },
    {
        "theme": "Agri-Inputs Seeds & Aquaculture",
        "subtheme": "Agrochemicals Seeds & Fertilizers",
        "allowed_ik": set(),
        "phrases": {
            "agrochemical": 10, "crop protection": 10, "pesticide": 10, "herbicide": 10,
            "insecticide": 10, "hybrid seed": 10, "fertilizer": 10, "urea": 9, "npk": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Agri-Inputs Seeds & Aquaculture",
        "subtheme": "Aquaculture Poultry & Agri-Processing",
        "allowed_ik": set(),
        "phrases": {
            "shrimp": 10, "aquaculture": 10, "prawn": 10, "fish feed": 10, "poultry": 10,
            "basmati": 10, "animal feed": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Paints Tiles & Home Decor",
        "subtheme": "Paints Coatings & Adhesives",
        "allowed_ik": set(),
        "phrases": {
            "decorative paint": 10, "paints and coatings": 10, "industrial coating": 9,
            "adhesive": 10, "sealant": 9, "waterproofing": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Paints Tiles & Home Decor",
        "subtheme": "Tiles Sanitaryware & Wood Panels",
        "allowed_ik": set(),
        "phrases": {
            "ceramic tile": 10, "vitrified tile": 10, "sanitaryware": 10, "faucet": 9,
            "plywood": 10, "mdf": 10, "laminate": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Packaging & Paper",
        "subtheme": "Flexible Packaging & Specialty Films",
        "allowed_ik": set(),
        "phrases": {
            "flexible packaging": 10, "bopp": 10, "bopet": 10, "packaging film": 10,
            "laminated tube": 10, "carton": 9, "corrugated": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Packaging & Paper",
        "subtheme": "Paper & Forest Products",
        "allowed_ik": set(),
        "phrases": {
            "writing and printing paper": 10, "paperboard": 10, "kraft paper": 10, "pulp and paper": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Semiconductors & Electronics",
        "subtheme": "OSAT & Chip Packaging",
        "allowed_ik": set(),
        "phrases": {
            "osat": 10, "semiconductor": 9, "chip packaging": 10, "wafer": 9, "silicon": 8,
        },
        "threshold": 8,
    },
    {
        "theme": "Semiconductors & Electronics",
        "subtheme": "EMS & Contract Manufacturing",
        "allowed_ik": set(),
        "phrases": {
            "electronics manufacturing services": 10, "ems": 9, "printed circuit board": 10,
            "pcb": 9, "contract manufacturing": 8,
        },
        "threshold": 8,
    },
    {
        "theme": "AI Cloud & Data Centers",
        "subtheme": "AI Servers & Cloud Infra",
        "allowed_ik": set(),
        "phrases": {
            "data center": 9, "data centre": 9, "colocation": 10, "supercomputing": 10,
            "ai server": 10, "cloud infrastructure": 9, "gpu": 8,
        },
        "threshold": 8,
    },
    {
        "theme": "India Defence & SpaceTech",
        "subtheme": "Aerospace & Defence Electronics",
        "allowed_ik": set(),
        "phrases": {
            "defence": 8, "defense": 8, "radar": 9, "avionics": 10, "electronic warfare": 10,
            "aerospace": 8, "military": 8,
        },
        "threshold": 8,
    },
    {
        "theme": "India Defence & SpaceTech",
        "subtheme": "SpaceTech & Satellites",
        "allowed_ik": set(),
        "phrases": {
            "satellite": 9, "space": 8, "isro": 10, "rocket": 9, "launch vehicle": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Power Grid & Smart Meters",
        "subtheme": "Smart Meters & Power Exchanges",
        "allowed_ik": set(),
        "phrases": {
            "smart meter": 10, "metering": 9, "ami": 9, "power exchange": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Power Grid & Smart Meters",
        "subtheme": "Transformers & HV T&D",
        "allowed_ik": set(),
        "phrases": {
            "transformer": 9, "switchgear": 9, "substation": 9, "transmission line": 9, "hvdc": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Power Grid & Smart Meters",
        "subtheme": "Cables & Conductors",
        "allowed_ik": set(),
        "phrases": {
            "wires and cables": 10, "power cable": 9, "conductor": 9, "ehv cable": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Renewables & Clean Energy",
        "subtheme": "Solar Modules Cells & Glass",
        "allowed_ik": set(),
        "phrases": {
            "solar module": 10, "solar cell": 10, "photovoltaic": 10, "solar glass": 10, "solar panel": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Renewables & Clean Energy",
        "subtheme": "Ethanol & Bio-Energy",
        "allowed_ik": set(),
        "phrases": {
            "ethanol": 10, "distillery": 8, "bio-energy": 10, "biogas": 9, "sugar": 7,
        },
        "threshold": 8,
    },
    {
        "theme": "Railways & Urban Metro",
        "subtheme": "Rolling Stock & Wagons",
        "allowed_ik": set(),
        "phrases": {
            "railway wagon": 10, "rolling stock": 10, "metro coach": 10, "locomotive": 9, "bogie": 10,
        },
        "threshold": 8,
    },
    {
        "theme": "Railways & Urban Metro",
        "subtheme": "Rail EPC Signalling & Finance",
        "allowed_ik": set(),
        "phrases": {
            "railway electrification": 10, "kavach": 10, "railway signalling": 10, "indian railways": 8,
        },
        "threshold": 8,
    },
    {
        "theme": "Water Recycling & ESG",
        "subtheme": "Water Treatment & Desalination",
        "allowed_ik": set(),
        "phrases": {
            "water treatment": 10, "wastewater": 10, "desalination": 10, "sewage treatment": 10, "effluent": 9,
        },
        "threshold": 8,
    },
    {
        "theme": "Water Recycling & ESG",
        "subtheme": "Recycling & Waste Management",
        "allowed_ik": set(),
        "phrases": {
            "recycling": 9, "waste management": 9, "e-waste": 10, "lead recycling": 10, "plastic recycling": 10,
        },
        "threshold": 8,
    },
]


def load_history():
    if os.path.exists(HISTORY_FILE):
        with open(HISTORY_FILE, "r") as f:
            return json.load(f)
    return {}


def save_history(history):
    os.makedirs(DATA_DIR, exist_ok=True)
    sorted_dates = sorted(history.keys())[-140:]
    trimmed = {d: history[d] for d in sorted_dates}
    with open(HISTORY_FILE, "w") as f:
        json.dump(trimmed, f)
    return trimmed


def load_cache_meta():
    if os.path.exists(SYMBOLS_CACHE_FILE):
        with open(SYMBOLS_CACHE_FILE, "r") as f:
            data = json.load(f)
            if isinstance(data, list):
                return {"symbols": set(data), "all_eq": False}
            return {
                "symbols": set(data.get("symbols", [])),
                "all_eq": bool(data.get("all_eq", False)),
            }
    return {"symbols": set(), "all_eq": False}


def save_cache_meta(symbols: set, all_eq: bool):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(SYMBOLS_CACHE_FILE, "w") as f:
        json.dump({"symbols": sorted(list(symbols)), "all_eq": all_eq}, f)


def load_profiles_cache():
    if os.path.exists(PROFILES_CACHE_FILE):
        try:
            with open(PROFILES_CACHE_FILE, "r") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_profiles_cache(cache: dict):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(PROFILES_CACHE_FILE, "w") as f:
        json.dump(cache, f)


def fetch_nse_equity_names() -> dict:
    url = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=15)
        if resp.status_code != 200:
            return {}
        df = pd.read_csv(io.StringIO(resp.text))
        df.columns = [c.strip() for c in df.columns]
        if "SYMBOL" not in df.columns or "NAME OF COMPANY" not in df.columns:
            return {}
        name_map = {}
        for _, row in df.iterrows():
            sym = str(row["SYMBOL"]).strip().upper()
            cname = str(row["NAME OF COMPANY"]).strip()
            if sym and cname:
                name_map[sym] = cname
        return name_map
    except Exception as e:
        print(f"EQUITY_L.csv skip: {e}")
        return {}


def fetch_nse_bhavcopy_for_date(dt: datetime, mapped_symbols: set, include_all_eq: bool = True):
    date_str = dt.strftime("%d%m%Y")
    url = f"https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{date_str}.csv"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=20)
        if resp.status_code != 200:
            return None
        df = pd.read_csv(io.StringIO(resp.text))
        df.columns = [c.strip() for c in df.columns]
        if "SYMBOL" not in df.columns or "SERIES" not in df.columns:
            return None

        df["SYMBOL"] = df["SYMBOL"].astype(str).str.strip().str.upper()
        df["SERIES"] = df["SERIES"].astype(str).str.strip().str.upper()

        if include_all_eq:
            df = df[
                df["SERIES"].isin(["EQ", "BE", "BZ"])
                | (df["SYMBOL"].isin(mapped_symbols) & df["SERIES"].isin(["SM", "ST", "SZ"]))
            ]
        else:
            df = df[df["SERIES"].isin(["EQ", "BE", "BZ", "SM", "ST", "SZ"]) & df["SYMBOL"].isin(mapped_symbols)]

        if "DATE1" in df.columns and not df.empty:
            actual_date = pd.to_datetime(df["DATE1"].iloc[0].strip()).strftime("%Y-%m-%d")
        else:
            actual_date = dt.strftime("%Y-%m-%d")

        records = {}
        for _, row in df.iterrows():
            sym = row["SYMBOL"]
            close_px = float(row["CLOSE_PRICE"])
            prev_px = float(row["PREV_CLOSE"])
            vol = int(float(row["TTL_TRD_QNTY"])) if "TTL_TRD_QNTY" in df.columns else 0
            records[sym] = {
                "close": close_px,
                "prev_close": prev_px,
                "volume": vol,
            }
        return actual_date, records
    except Exception as e:
        print(f"Bhavcopy skip {date_str}: {e}")
        return None


def backfill_history(history: dict, mapped_symbols: set, nse_name_map: dict, days_back: int = 195):
    now_ist = datetime.now(IST)
    meta = load_cache_meta()
    known_universe = mapped_symbols | set(nse_name_map.keys())
    newly_added_symbols = known_universe - meta["symbols"]
    mode_upgraded = INCLUDE_ALL_NSE_EQUITIES and not meta["all_eq"]

    for i in range(days_back, -1, -1):
        dt = now_ist - timedelta(days=i)
        if dt.weekday() >= 5:
            continue
        iso_guess = dt.strftime("%Y-%m-%d")
        if i == 0 and now_ist.hour < 18:
            continue

        if iso_guess in history and not newly_added_symbols and not mode_upgraded:
            continue

        res = fetch_nse_bhavcopy_for_date(dt, mapped_symbols, include_all_eq=INCLUDE_ALL_NSE_EQUITIES)
        if res:
            actual_date, records = res
            if actual_date not in history:
                history[actual_date] = {}
            for s, r in records.items():
                history[actual_date][s] = {"c": r["close"], "v": r["volume"]}
            print(f"Cached EOD Bhavcopy for {actual_date} ({len(records)} symbols)")
            time.sleep(0.35)

    save_cache_meta(known_universe, INCLUDE_ALL_NSE_EQUITIES)
    return save_history(history)


def fetch_wikipedia_summary(company_name: str) -> str:
    if not company_name:
        return ""
    clean = re.sub(
        r"\b(Limited|Ltd\.?|Private|Pvt\.?|India|Industries|Corporation|Corp\.?|Enterprises|Holdings?)\b",
        "",
        company_name,
        flags=re.IGNORECASE,
    )
    clean = re.sub(r"[,().]", " ", clean)
    clean = re.sub(r"\s+", " ", clean).strip()
    if len(clean) < 3:
        return ""
    try:
        slug = urllib.parse.quote(clean.replace(" ", "_"))
        url = f"https://en.wikipedia.org/api/rest_v1/page/summary/{slug}"
        resp = requests.get(url, headers=WIKI_HEADERS, timeout=5)
        if resp.status_code == 200:
            data = resp.json()
            if data.get("type") == "standard":
                extract = str(data.get("extract") or "").strip()
                if len(extract) > 40:
                    return extract[:900]
    except Exception:
        pass
    return ""


def fetch_single_nse_profile(sym: str, company_name: str):
    try:
        info = yf.Ticker(f"{sym}.NS").info or {}
        summary = str(info.get("longBusinessSummary") or "").strip()
        ind_key = str(info.get("industryKey") or "").strip().lower()
        sec_key = str(info.get("sectorKey") or "").strip().lower()
        best_name = str(info.get("longName") or info.get("shortName") or company_name or "").strip()

        if not summary:
            summary = fetch_wikipedia_summary(best_name)

        return sym, {
            "ik": ind_key,
            "sk": sec_key,
            "sum": summary[:1100],
        }
    except Exception:
        summary = fetch_wikipedia_summary(company_name)
        return sym, {"ik": "", "sk": "", "sum": summary[:1100]} if summary else None


def enrich_profiles_cache(symbols_by_turnover: list, nse_name_map: dict, cache: dict):
    missing = [
        s for s in symbols_by_turnover
        if not cache.get(s, {}).get("sum") and not cache.get(s, {}).get("wiki_checked")
    ]
    if not missing:
        return cache

    batch = missing[:MAX_NEW_PROFILES_PER_RUN]
    print(f"Fetching business descriptions for {len(batch)} NSE stocks ({len(cache)} cached)...")

    updated = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {
            pool.submit(fetch_single_nse_profile, sym, nse_name_map.get(sym, "")): sym
            for sym in batch
        }
        for fut in as_completed(futures):
            sym, profile = fut.result()
            existing = cache.get(sym, {})
            existing["wiki_checked"] = 1
            if profile:
                if profile.get("ik"):
                    existing["ik"] = profile["ik"]
                if profile.get("sk"):
                    existing["sk"] = profile["sk"]
                if profile.get("sum"):
                    existing["sum"] = profile["sum"]
            cache[sym] = existing
            updated += 1

    if updated > 0:
        save_profiles_cache(cache)
    return cache


def classify_with_gemini_llm(symbols_by_turnover: list, nse_name_map: dict, cache: dict, allowed_pairs: list):
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return cache

    to_classify = [
        s for s in symbols_by_turnover
        if cache.get(s) and cache[s].get("llm_v") != 2
    ]
    if not to_classify:
        return cache

    taxonomy_text = "\n".join([f"- {t} > {st}" for t, st in allowed_pairs])
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash-lite:generateContent"
    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": api_key,
    }

    batch_size = 60
    batches = [to_classify[i : i + batch_size] for i in range(0, len(to_classify), batch_size)][:MAX_LLM_BATCHES_PER_RUN]
    classified_count = 0

    for b_idx, batch in enumerate(batches):
        items_lines = []
        for sym in batch:
            cname = nse_name_map.get(sym, sym)
            prof = cache.get(sym, {})
            desc = (prof.get("sum") or prof.get("ik") or "").replace("\n", " ")[:450]
            items_lines.append(f"{sym} | {cname} | {desc}")

        prompt = (
            "You are an Indian equity research analyst. Classify each NSE stock into its SINGLE most accurate "
            "Theme and SubTheme based on the actual nature of its core revenue-generating business.\n\n"
            "Pick ONLY from these exact Theme > SubTheme pairs:\n"
            f"{taxonomy_text}\n\n"
            "Return ONLY a JSON object mapping each NSE ticker symbol to {\"t\": \"Theme\", \"s\": \"SubTheme\"}.\n\n"
            "Stocks:\n" + "\n".join(items_lines)
        )

        payload = {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "thinkingConfig": {"thinkingLevel": "MINIMAL"},
            },
        }

        try:
            resp = requests.post(url, headers=headers, json=payload, timeout=45)
            if resp.status_code != 200:
                break
            raw_text = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(raw_text)
            valid_set = set(allowed_pairs)

            for sym, val in parsed.items():
                sym_u = sym.strip().upper()
                if sym_u in cache and isinstance(val, dict):
                    t_val = str(val.get("t", "")).strip()
                    s_val = str(val.get("s", "")).strip()
                    if (t_val, s_val) in valid_set:
                        cache[sym_u]["ai_t"] = t_val
                        cache[sym_u]["ai_s"] = s_val
                        cache[sym_u]["llm_v"] = 2
                        classified_count += 1
            time.sleep(0.4)
        except Exception:
            break

    if classified_count > 0:
        save_profiles_cache(cache)
    return cache


def split_core_and_body(text: str):
    clean = re.sub(r"\s+", " ", (text or "").lower()).strip()
    sentences = re.split(r"(?<=[.!?])\s+", clean)
    core = " ".join(sentences[:2])
    body = " ".join(sentences[2:])
    return core, body


def score_phrase_match(core_text: str, body_text: str, phrase: str, weight: int) -> float:
    if len(phrase) <= 4 and phrase.isalpha():
        pat = rf"\b{re.escape(phrase)}\b"
        if re.search(pat, core_text):
            return weight * 3.0
        if re.search(pat, body_text):
            return weight * 1.0
        return 0.0
    if phrase in core_text:
        return weight * 3.0
    if phrase in body_text:
        return weight * 1.0
    return 0.0


def classify_nse_stock_smart(sym: str, company_name: str, profile: dict):
    prof = profile or {}

    if prof.get("llm_v") == 2 and prof.get("ai_t") and prof.get("ai_s"):
        return (prof["ai_t"], prof["ai_s"])

    ik = prof.get("ik", "")
    summary = prof.get("sum", "")
    cname = company_name or ""

    core_text, body_text = split_core_and_body(f"{cname}. {summary}")
    best_pair = None
    best_score = 0.0

    for rule in SCORED_SUBTHEMES:
        if ik and rule["allowed_ik"] and ik not in rule["allowed_ik"]:
            continue
        score = 0.0
        for phrase, weight in rule["phrases"].items():
            score += score_phrase_match(core_text, body_text, phrase, weight)
        if score >= rule["threshold"] and score > best_score:
            best_score = score
            best_pair = (rule["theme"], rule["subtheme"])

    if best_pair:
        return best_pair

    if ik in YF_INDUSTRY_MAP:
        return YF_INDUSTRY_MAP[ik]

    cn = cname.lower()
    if any(k in cn for k in ("cyber", "quick heal", "emudhra", "saksoft", "subex", "protean", "infosec")):
        return ("Cybersecurity & Digital Trust", "Cybersecurity Software & Managed Security")
    if any(k in cn for k in ("fintech", "paytm", "mobikwik", "payment", "zaggle", "infibeam")):
        return ("Fintech & Digital Payments", "Digital Payments & Merchant Tech")
    if any(k in cn for k in ("drone", "unmanned", "robotics", "automation")):
        return ("Drones Robotics & Automation", "Drones & Unmanned Systems")
    if any(k in cn for k in ("educat", "edutech", "learning", "school", "academy", "career", "niit", "aptech", "physicswallah", "tutorial")):
        return ("Education & EdTech", "EdTech & Test Prep Platforms")
    if any(k in cn for k in ("fertiliz", "agro", "pesticide", "seed", "aqua", "shrimp", "poultry")):
        return ("Agri-Inputs Seeds & Aquaculture", "Agrochemicals Seeds & Fertilizers")
    if any(k in cn for k in ("paint", "ceramic", "tile", "plywood", "laminate", "sanitary", "adhesive")):
        return ("Paints Tiles & Home Decor", "Paints Coatings & Adhesives")
    if any(k in cn for k in ("packag", "polyplex", "paper", "pulp", "board")):
        return ("Packaging & Paper", "Flexible Packaging & Specialty Films")
    if any(k in cn for k in ("pharma", "laborator", "lifescience", "biotech", "drugs", "remedies", "medica")):
        return ("Pharma & Life Sciences", "Specialty & Domestic Pharma")
    if any(k in cn for k in ("hospital", "healthcare", "diagnostic", "clinic", "medtech")):
        return ("Hospitals & Diagnostics", "Multi-Specialty Hospital Chains")
    if any(k in cn for k in ("bank",)):
        return ("Banking", "Regional & Mid Private Banks")
    if any(k in cn for k in ("financ", "capital", "fincorp", "housing", "credit", "leasing", "invest")):
        return ("NBFCs & Microfinance", "Consumer & Diversified NBFCs")
    if any(k in cn for k in ("securit", "broking", "wealth", "asset management", "mutual")):
        return ("Capital Markets & WealthTech", "Brokers AMCs & Wealth Managers")
    if any(k in cn for k in ("insurance", "assurance")):
        return ("Insurance", "General & Health Insurance")
    if any(k in cn for k in ("chem", "fluor", "dye", "pigment")):
        return ("Chemicals & Agrochemicals", "Specialty & Fluorochemicals")
    if any(k in cn for k in ("steel", "metal", "alloys", "iron", "mining", "aluminium", "copper", "zinc", "pipe", "tube")):
        return ("Metals Mining & Pipes", "Ferrous Steel")
    if any(k in cn for k in ("solar", "renew", "wind", "green energy", "biofuel", "ethanol")):
        return ("Renewables & Clean Energy", "Solar Pumps & EPC")
    if any(k in cn for k in ("power", "electric", "transformer", "cable", "conductor", "energy", "grid")):
        return ("Power Grid & Smart Meters", "Transformers & HV T&D")
    if any(k in cn for k in ("defence", "defense", "aerospace", "shipyard", "shipbuilding")):
        return ("India Defence & SpaceTech", "Aerospace & Defence Electronics")
    if any(k in cn for k in ("rail", "wagon", "metro")):
        return ("Railways & Urban Metro", "Rail EPC Signalling & Finance")
    if any(k in cn for k in ("auto", "motor", "tyre", "bearing", "forge", "forging", "gear")):
        return ("EV & Auto Ecosystem", "EV Batteries & Auto Components")
    if any(k in cn for k in ("infra", "construct", "project", "buildcon", "engineering")):
        return ("Infrastructure & EPC", "Heavy EPC & Civil Engineering")
    if any(k in cn for k in ("realty", "estate", "developer", "properti", "housing")):
        return ("Real Estate & REITs", "Residential & Commercial Developers")
    if any(k in cn for k in ("cement",)):
        return ("Cement & Building Materials", "Cement Manufacturers")
    if any(k in cn for k in ("textile", "spin", "yarn", "garment", "apparel", "fabric", "denim", "mill")):
        return ("Textiles & Apparel", "Home & Technical Textiles")
    if any(k in cn for k in ("hotel", "resort", "hospitality", "tourism", "travel", "airway", "aviation")):
        return ("Hotels Aviation & Tourism", "Hotels & Hospitality")
    if any(k in cn for k in ("logistic", "port", "shipping", "cargo", "transport", "express", "warehouse")):
        return ("Logistics Ports & Shipping", "Rail Road & Express Logistics")
    if any(k in cn for k in ("telecom", "wireless", "communication", "optical")):
        return ("Telecom & Connectivity", "Telecom Equipment & Optical Fiber")
    if any(k in cn for k in ("water", "enviro", "recycl", "waste")):
        return ("Water Recycling & ESG", "Water Treatment & Desalination")
    if any(k in cn for k in ("media", "entertain", "broadcast", "film", "studio", "gaming", "television")):
        return ("Media Gaming & Entertainment", "Broadcasters Multiplexes & Music")
    if any(k in cn for k in ("food", "dairy", "milk", "sugar", "tea", "coffee", "brewer", "distiller", "fmcg")):
        return ("FMCG Staples & Beverages", "Packaged Foods & Dairy")
    if any(k in cn for k in ("jewel", "gold", "diamond", "retail", "fashion", "footwear", "appliance")):
        return ("Consumer Discretionary & Retail", "Apparel & Value Retail")
    if any(k in cn for k in ("soft", "tech", "infotech", "system", "digital", "cloud", "data")):
        return ("IT Services & ER&D", "Mid-Cap IT & ER&D")

    return ("Industrial Engineering & Services", "Industrial Consumables & Pumps")


def fetch_zerodha_intraday(symbols: list):
    """Fetches real-time quotes from Zerodha Kite Connect in batches of 500 (~2s for 2,200 stocks)."""
    api_key = os.getenv("KITE_API_KEY", "").strip()
    access_token = os.getenv("KITE_ACCESS_TOKEN", "").strip()
    if not api_key or not access_token:
        return None

    try:
        from kiteconnect import KiteConnect

        kite = KiteConnect(api_key=api_key)
        kite.set_access_token(access_token)

        live_data = {}
        for i in range(0, len(symbols), 500):
            batch = [f"NSE:{s}" for s in symbols[i : i + 500]]
            quotes = kite.quote(batch)
            for key, q in quotes.items():
                sym = key.replace("NSE:", "")
                ltp = float(q.get("last_price", 0))
                prev_close = float(q.get("ohlc", {}).get("close", ltp))
                if ltp > 0:
                    live_data[sym] = {
                        "price": ltp,
                        "prev_close": prev_close,
                        "volume": int(q.get("volume", 0)),
                    }
            time.sleep(0.35)
        return live_data if live_data else None
    except Exception as e:
        print(f"Zerodha intraday fallback triggered: {e}")
        return None


def fetch_yfinance_intraday_15m(symbols: list, today_iso: str):
    """Fetches actual 15-minute intraday candles for today across all NSE stocks (~15s total)."""
    live_data = {}
    chunk_size = 450

    for i in range(0, len(symbols), chunk_size):
        chunk = symbols[i : i + chunk_size]
        tickers = [f"{s}.NS" for s in chunk]
        try:
            df = yf.download(
                tickers,
                period="2d",
                interval="15m",
                group_by="ticker",
                threads=True,
                progress=False,
            )
            if df is None or df.empty:
                continue

            avail = set(df.columns.get_level_values(0)) if len(chunk) > 1 else {tickers[0]}
            for s in chunk:
                t = f"{s}.NS"
                if t not in avail:
                    continue
                try:
                    sub = df[t].dropna(subset=["Close"]) if len(chunk) > 1 else df.dropna(subset=["Close"])
                    if sub.empty:
                        continue
                    # Convert UTC index to IST and isolate today's session bars
                    idx_ist = sub.index.tz_convert(IST) if sub.index.tz is not None else sub.index.tz_localize("UTC").tz_convert(IST)
                    today_mask = idx_ist.strftime("%Y-%m-%d") == today_iso
                    today_bars = sub[today_mask]
                    prev_bars = sub[~today_mask]

                    if today_bars.empty:
                        continue

                    ltp = float(today_bars["Close"].iloc[-1])
                    vol = int(today_bars["Volume"].fillna(0).sum())
                    prev_close = float(prev_bars["Close"].iloc[-1]) if not prev_bars.empty else ltp

                    if ltp > 0:
                        live_data[s] = {
                            "price": ltp,
                            "prev_close": prev_close,
                            "volume": vol,
                        }
                except Exception:
                    continue
            time.sleep(0.25)
        except Exception as e:
            print(f"yfinance 15m chunk warning: {e}")

    return live_data if live_data else None


def extract_close(entry):
    if isinstance(entry, dict):
        return entry.get("c")
    return entry


def extract_vol(entry):
    if isinstance(entry, dict):
        return entry.get("v", 0)
    return 0


def pct_change(curr, past):
    if curr and past and past > 0:
        return round(((curr - past) / past) * 100, 2)
    return 0.0


def build_split_adjusted_series(sym: str, hist_dates: list, history: dict, live_prev_close: float = None):
    """Builds a split/bonus-adjusted close list for a stock so corporate actions (like SPAL) never distort 1W-6M %."""
    raw = []
    for d in hist_dates:
        c = extract_close(history[d].get(sym))
        if c and c > 0:
            raw.append((d, float(c)))
    if not raw:
        return []

    # 1. Anchor latest historical close to live_prev_close if an overnight split/bonus occurred since last Bhavcopy
    adj_closes = [c for _, c in raw]
    if live_prev_close and live_prev_close > 0:
        ratio_latest = live_prev_close / adj_closes[-1]
        if ratio_latest < 0.72 or ratio_latest > 1.38:
            adj_closes = [c * ratio_latest for c in adj_closes]

    # 2. Walk backwards through history to neutralize any historical overnight split/bonus (>38% gap)
    cum_factor = 1.0
    normalized = [0.0] * len(adj_closes)
    normalized[-1] = adj_closes[-1]
    for idx in range(len(adj_closes) - 2, -1, -1):
        newer = adj_closes[idx + 1]
        older = adj_closes[idx]
        step_ratio = older / newer if newer > 0 else 1.0
        if step_ratio > 1.38 or step_ratio < 0.65:
            cum_factor *= (newer / older)
        normalized[idx] = older * cum_factor

    return normalized


def build_dashboard_json():
    themes_df = pd.read_csv(THEMES_FILE)
    themes_df["Theme"] = themes_df["Theme"].str.strip().map(lambda t: THEME_ALIAS_MAP.get(t, t))
    themes_df["SubTheme"] = themes_df["SubTheme"].str.strip()
    themes_df["Symbol"] = themes_df["Symbol"].str.strip().str.upper()

    mapped_symbols = set(themes_df["Symbol"].unique().tolist())

    now_ist = datetime.now(IST)
    today_iso = now_ist.strftime("%Y-%m-%d")
    is_market_hours = (
        now_ist.weekday() < 5
        and ((now_ist.hour == 9 and now_ist.minute >= 15) or (10 <= now_ist.hour <= 15))
    )

    history = load_history()

    # Only run heavy Bhavcopy backfill & EQUITY_L fetch outside market hours so intraday updates stay fast (~15s)
    if not is_market_hours or not history:
        nse_name_map = fetch_nse_equity_names()
        history = backfill_history(history, mapped_symbols, nse_name_map, days_back=195)
    else:
        nse_name_map = {}

    sorted_dates = sorted(history.keys())
    latest_date = sorted_dates[-1] if sorted_dates else None
    all_universe = sorted(
        list(mapped_symbols | (set(history[latest_date].keys()) if latest_date else set()))
    )

    current_quotes = {}
    source_label = "NSE EOD Bhavcopy"
    market_status = "Closed (EOD)"

    if is_market_hours:
        market_status = "Live (Market Open)"
        kite_quotes = fetch_zerodha_intraday(all_universe)
        if kite_quotes:
            current_quotes = kite_quotes
            source_label = "Live 10m • Zerodha Kite & NSE EOD"
        else:
            yf_quotes = fetch_yfinance_intraday_15m(all_universe, today_iso)
            if yf_quotes:
                current_quotes = yf_quotes
                source_label = "Intraday 15m • Yahoo & NSE EOD"

    # Fill any symbols without intraday ticks from latest NSE Bhavcopy EOD so all ~2,200 stocks stay loaded all day
    if sorted_dates:
        prev_date = sorted_dates[-2] if len(sorted_dates) >= 2 else latest_date
        for sym in all_universe:
            curr_entry = history[latest_date].get(sym)
            prev_entry = history[prev_date].get(sym, curr_entry)
            hist_curr_px = extract_close(curr_entry)
            hist_prev_px = extract_close(prev_entry)

            if sym in current_quotes:
                # Prefer official NSE Bhavcopy close as prev_close unless a split/bonus occurred overnight
                if hist_curr_px and latest_date != today_iso:
                    yf_prev = current_quotes[sym]["prev_close"]
                    if yf_prev > 0 and 0.72 <= (yf_prev / hist_curr_px) <= 1.38:
                        current_quotes[sym]["prev_close"] = hist_curr_px
            elif hist_curr_px:
                current_quotes[sym] = {
                    "price": hist_curr_px,
                    "prev_close": hist_prev_px,
                    "volume": extract_vol(curr_entry),
                }

    if not is_market_hours and latest_date:
        source_label = f"NSE EOD Bhavcopy ({latest_date})"

    hist_dates = [d for d in sorted_dates if d != today_iso] or sorted_dates
    recent_20_dates = hist_dates[-20:]

    stock_metrics = {}
    avg_dv_20d_map = {}

    for sym in all_universe:
        q = current_quotes.get(sym)
        if not q:
            continue
        px = q["price"]
        vol = q.get("volume", 0)

        # Compute 20-day average daily rupee turnover from Bhavcopy history for accurate RVOL
        turnovers = []
        for d in recent_20_dates:
            e = history[d].get(sym)
            c, v = extract_close(e), extract_vol(e)
            if c and v:
                turnovers.append(float(c) * float(v))
        avg_dv_20d_map[sym] = (sum(turnovers) / len(turnovers)) if turnovers else (px * vol)

        # Compute split-adjusted historical closes so corporate actions never distort 1W-6M %
        adj_series = build_split_adjusted_series(sym, hist_dates, history, q.get("prev_close"))

        def ret_from_adj(days_back):
            if not adj_series:
                return 0.0
            idx = max(0, len(adj_series) - days_back)
            return pct_change(px, adj_series[idx])

        stock_metrics[sym] = {
            "symbol": sym,
            "price": round(px, 2),
            "volume": vol,
            "r1d": pct_change(px, q["prev_close"]),
            "r1w": ret_from_adj(5),
            "r1m": ret_from_adj(21),
            "r3m": ret_from_adj(63),
            "r6m": ret_from_adj(126),
        }

    unmapped_by_turnover = sorted(
        [s for s in stock_metrics.keys() if s not in mapped_symbols],
        key=lambda s: avg_dv_20d_map.get(s, 0),
        reverse=True,
    )

    allowed_pairs = sorted(
        list(
            set(zip(themes_df["Theme"], themes_df["SubTheme"]))
            | set(YF_INDUSTRY_MAP.values())
            | {(r["theme"], r["subtheme"]) for r in SCORED_SUBTHEMES}
        )
    )

    profiles_cache = load_profiles_cache()
    # Only scrape new profiles / run LLM outside market hours so intraday runs complete in ~15 seconds
    if INCLUDE_ALL_NSE_EQUITIES and not is_market_hours:
        if not nse_name_map:
            nse_name_map = fetch_nse_equity_names()
        profiles_cache = enrich_profiles_cache(unmapped_by_turnover, nse_name_map, profiles_cache)
        profiles_cache = classify_with_gemini_llm(unmapped_by_turnover, nse_name_map, profiles_cache, allowed_pairs)

    hierarchy = {}
    all_unique_loaded = {}

    for _, row in themes_df.iterrows():
        t_name = row["Theme"]
        s_name = row["SubTheme"]
        sym = row["Symbol"]
        if sym in stock_metrics:
            hierarchy.setdefault(t_name, {}).setdefault(s_name, {})[sym] = stock_metrics[sym]
            all_unique_loaded[sym] = stock_metrics[sym]

    if INCLUDE_ALL_NSE_EQUITIES:
        for sym in unmapped_by_turnover:
            m = stock_metrics[sym]
            t_name, s_name = classify_nse_stock_smart(
                sym,
                nse_name_map.get(sym, ""),
                profiles_cache.get(sym, {}),
            )
            hierarchy.setdefault(t_name, {}).setdefault(s_name, {})[sym] = m
            all_unique_loaded[sym] = m

    ticker_themes_map = {}
    for t_name, sub_dict in hierarchy.items():
        for s_name, sym_map in sub_dict.items():
            for sym in sym_map.keys():
                ticker_themes_map.setdefault(sym, set()).add(t_name)

    def calc_flow_stats(stocks_list):
        n = len(stocks_list)
        r1d = round(sum(s["r1d"] for s in stocks_list) / n, 2)
        r1w = round(sum(s["r1w"] for s in stocks_list) / n, 2)
        r1m = round(sum(s["r1m"] for s in stocks_list) / n, 2)
        r3m = round(sum(s["r3m"] for s in stocks_list) / n, 2)
        r6m = round(sum(s["r6m"] for s in stocks_list) / n, 2)
        adv = sum(1 for s in stocks_list if s["r1d"] > 0)
        dec = sum(1 for s in stocks_list if s["r1d"] < 0)

        tot_dv_today = 0.0
        tot_dv_avg = 0.0
        net_dv = 0.0
        for s in stocks_list:
            sym = s["symbol"]
            dv_today = float(s["price"]) * float(s.get("volume", 0))
            avg_dv = avg_dv_20d_map.get(sym, dv_today)
            tot_dv_today += dv_today
            tot_dv_avg += avg_dv
            if s["r1d"] > 0:
                net_dv += dv_today
            elif s["r1d"] < 0:
                net_dv -= dv_today

        rvol = round(tot_dv_today / tot_dv_avg, 2) if tot_dv_avg > 0 else 1.0
        accel = round(r1w - (r1m / 4.0), 2)
        breadth_ratio = adv / max(1, n)
        rvol_capped = min(rvol, 3.5)
        flow_score = round(((r1d * 0.5) + (r1w * 0.3) + (accel * 0.2)) * rvol_capped * (0.5 + breadth_ratio), 2)

        return {
            "count": n,
            "r1d": r1d,
            "r1w": r1w,
            "r1m": r1m,
            "r3m": r3m,
            "r6m": r6m,
            "advancers": adv,
            "decliners": dec,
            "rvol": rvol,
            "net_dv": round(net_dv, 0),
            "accel": accel,
            "flow_score": flow_score,
        }

    themes_output = []
    for t_name, sub_dict in hierarchy.items():
        subthemes_output = []
        theme_stocks_seen = {}

        for s_name, sym_map in sub_dict.items():
            stocks_list = []
            for sym, st in sym_map.items():
                st_copy = dict(st)
                other_themes = sorted([ot for ot in ticker_themes_map.get(sym, set()) if ot != t_name])
                if other_themes:
                    st_copy["also_in"] = other_themes
                stocks_list.append(st_copy)
                theme_stocks_seen[sym] = st_copy

            if not stocks_list:
                continue
            stocks_list.sort(key=lambda x: x["r1d"], reverse=True)
            stats = calc_flow_stats(stocks_list)
            subthemes_output.append(
                {
                    "name": s_name,
                    **stats,
                    "leader": stocks_list[0]["symbol"],
                    "stocks": stocks_list,
                }
            )

        if not theme_stocks_seen:
            continue

        all_t_stocks = list(theme_stocks_seen.values())
        t_stats = calc_flow_stats(all_t_stocks)
        subthemes_output.sort(key=lambda x: x["flow_score"], reverse=True)

        themes_output.append(
            {
                "name": t_name,
                "subtheme_count": len(subthemes_output),
                "stock_count": t_stats["count"],
                "r1d": t_stats["r1d"],
                "r1w": t_stats["r1w"],
                "r1m": t_stats["r1m"],
                "r3m": t_stats["r3m"],
                "r6m": t_stats["r6m"],
                "advancers": t_stats["advancers"],
                "decliners": t_stats["decliners"],
                "rvol": t_stats["rvol"],
                "net_dv": t_stats["net_dv"],
                "accel": t_stats["accel"],
                "flow_score": t_stats["flow_score"],
                "leader": max(all_t_stocks, key=lambda x: x["r1d"])["symbol"],
                "subthemes": subthemes_output,
            }
        )

    themes_output.sort(key=lambda x: x["flow_score"], reverse=True)

    total_adv = sum(1 for s in all_unique_loaded.values() if s["r1d"] > 0)
    total_dec = sum(1 for s in all_unique_loaded.values() if s["r1d"] < 0)

    payload = {
        "updated_at": now_ist.strftime("%d %b %Y, %I:%M %p IST"),
        "currency": "INR",
        "source": source_label,
        "market_status": market_status,
        "summary": {
            "themes": len(themes_output),
            "subthemes": sum(t["subtheme_count"] for t in themes_output),
            "stocks": len(all_unique_loaded),
            "advancers": total_adv,
            "decliners": total_dec,
        },
        "themes": themes_output,
    }

    os.makedirs(DATA_DIR, exist_ok=True)
    with open(OUTPUT_FILE, "w") as f:
        json.dump(payload, f, indent=2)
    print(f"Successfully wrote {OUTPUT_FILE} ({len(themes_output)} themes, {len(all_unique_loaded)} stocks)")


if __name__ == "__main__":
    build_dashboard_json()
