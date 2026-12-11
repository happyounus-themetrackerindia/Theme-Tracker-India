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
        try:
            with open(HISTORY_FILE, "r") as f:
                data = json.load(f)
                return data if isinstance(data, dict) else {}
        except Exception:
            return {}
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
        try:
            with open(SYMBOLS_CACHE_FILE, "r") as f:
                data = json.load(f)
                if isinstance(data, list):
                    return {"symbols": set(data), "all_eq": False}
                return {
                    "symbols": set(data.get("symbols", [])),
                    "all_eq": bool(data.get("all_eq", False)),
                }
        except Exception:
            return {"symbols": set(), "all_eq": False}
    return {"symbols": set(), "all_eq": False}


def save_cache_meta(symbols: set, all_eq: bool):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(SYMBOLS_CACHE_FILE, "w") as f:
        json.dump({"symbols": sorted(list(symbols)), "all_eq": all_eq}, f)


def load_profiles_cache():
    if os.path.exists(PROFILES_CACHE_FILE):
        try:
