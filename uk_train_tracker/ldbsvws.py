import os
import requests

from uk_train_tracker.constants import LDBSVWS_API_URLS

REQUEST_TIMEOUT = 10  # seconds


def get_station_info(crs):
    url = f"{LDBSVWS_API_URLS.STATION_INFO}/stations/{crs}"
    headers = {
        "x-apikey": os.environ.get("LDBSVWS_STATION_INFO_API_KEY"),
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0",
    }
    response = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    data = response.json()
    return data


def find_service_rid(uid, sdd):
    url = f"{LDBSVWS_API_URLS.QUERY_SERVICE}/QueryServices/{uid}/{sdd}"
    headers = {
        "x-apikey": os.environ.get("LDBSVWS_QUERY_SERVICE_API_KEY"),
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0",
    }
    response = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    data = response.json()
    # serviceList is null/empty when the UID isn't running on that date
    for service in (data or {}).get("serviceList") or []:
        if service.get("uid") == uid:
            return service.get("rid")
    return None


def find_service_details(rid):
    url = f"{LDBSVWS_API_URLS.QUERY_SERVICE}/GetServiceDetailsByRID/{rid}"
    headers = {
        "x-apikey": os.environ.get("LDBSVWS_QUERY_SERVICE_API_KEY"),
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0",
    }
    response = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    data = response.json()
    if not data:
        return None
    return data.get("locations")


def get_cancel_reason(reason_code):
    url = f"{LDBSVWS_API_URLS.REFERENCE_DATA}/GetReasonCode/{reason_code}"
    headers = {
        "x-apikey": os.environ.get("LDBSVWS_REFERENCE_DATA_API_KEY"),
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0",
    }
    response = requests.get(url, headers=headers, timeout=5)
    return response.json().get("cancReason", None)


def get_late_reason(reason_code):
    url = f"{LDBSVWS_API_URLS.REFERENCE_DATA}/GetReasonCode/{reason_code}"
    headers = {
        "x-apikey": os.environ.get("LDBSVWS_REFERENCE_DATA_API_KEY"),
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0",
    }
    response = requests.get(url, headers=headers, timeout=5)
    return response.json().get("lateReason", None)
