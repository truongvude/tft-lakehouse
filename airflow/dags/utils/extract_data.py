import os
import requests
import logging
import time
from .common import save_to_json

logger = logging.getLogger(__name__)

def get_raw_dim(name, path):
    url = f"https://raw.communitydragon.org/latest/plugins/rcp-be-lol-game-data/global/vi_vn/v1/{name}.json"
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()
        save_to_json(data, os.path.join(path, f"{name}.json"))
        logger.info(f"Saved file to {path}")
        return response.status_code
    except requests.RequestException as e:
        logger.error(f"Failed to fetch API from {url}: {e}")
        raise RuntimeError(f"API request failed: {e}")
    except ValueError as e:
        logger.error(f"Invalid API response from {url}: {e}")
        raise RuntimeError(f"Invalid API response: {e}")
    
def get_list_challenger(path, server, rank, queue, headers):
    list_player = []
    url = f"https://{server}.api.riotgames.com/tft/league/v1/{rank}?queue={queue}"
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        data = response.json()
    
        save_to_json(data, os.path.join(path, f"{server}_{rank}_players.json"))
        logger.info(f"Save file to {path}!")
        for entry in data["entries"]:
            list_player.append(entry["puuid"])
        logger.info(f"{response.status_code} - Success fetch api from {url}")
        return response.status_code, list_player  
    except requests.RequestException as e:
        logger.warning(f"Failed to fetch api from {url}: {e}")
        return None, None
    

def get_player_match(puuid, start_time, count, region, headers):
    url = f"https://{region}.api.riotgames.com/tft/match/v1/matches/by-puuid/{puuid}/ids?start=0&endTime={int(start_time)+86400}&startTime={int(start_time)}&count={count}"
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        logger.info(f"{response.status_code} - Success fetch api from {url}")
        return response.status_code, response.json()
    except requests.RequestException as e:
        logger.warning(f"Failed to fetch api from {url}: {e}")
        return None, None
    

def get_match_info(match_id, region, headers):
    url = f"https://{region}.api.riotgames.com/tft/match/v1/matches/{match_id}"
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        logger.info(f"{response.status_code} - Success fetch api from {url}")
        return response.status_code, response.json()
    except requests.RequestException as e:
        logger.warning(f"Failed to fetch api from {url}: {e}")
        return None, None
    

def get_all_match(region, list_player, start_time, count, folder_path, headers):
    list_match = []
    for player in list_player:
        time.sleep(1.3)
        _, player_match = get_player_match(player, start_time, count, region, headers)
        if player_match is None:
            continue
        file_path = save_to_json(player_match, os.path.join(folder_path, f"match_{player}.json"))
        logger.info(f"Save file to {file_path}!")
        list_match.extend(player_match)

    return set(list_match)
    
def get_all_match_info(list_match, region, folder_path, headers):
    for match_id in list_match:
        time.sleep(1.3)
        _, match_info = get_match_info(match_id, region, headers)
        if match_info is None:
            continue
        file_path = save_to_json(match_info, os.path.join(folder_path, f"{match_id}.json"))
        logger.info(f"Save file to {file_path}!")

    return folder_path
