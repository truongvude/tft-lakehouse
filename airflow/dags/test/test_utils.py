import requests
import os
import json
from utils.common import save_to_json
from utils.extract_data import get_all_match_info, get_all_match, get_raw_dim, get_list_challenger, get_player_match, get_match_info
import pytest


def test_save_to_json(tmp_path):
    file = tmp_path/"data"/"output.json"
    data = {"x": 1}

    save_to_json(data, file)

    assert file.exists()

    assert json.load(open(file)) == data

@pytest.mark.parametrize(
    "raise_exc, status_code, expected_data",
    [
        (None, 200, {"a": 1}),
        (requests.HTTPError("Fail"), None, None)
    ]
)
def test_get_raw_dim(mocker, raise_exc, status_code, expected_data):
    mock_response = mocker.Mock()
    mock_response.status_code = None
    mock_response.raise_for_status.return_value = None
    if raise_exc:
        mock_response.raise_for_status.side_effect = raise_exc
    else:
        mock_response.status_code = 200
        mock_response.json.return_value = expected_data

    mock_get = mocker.patch("utils.extract_data.requests.get", return_value=mock_response)
    mock_save = mocker.patch("utils.extract_data.save_to_json")
    
    response_code = get_raw_dim("tftchampions", "/tmp")

    url = "https://raw.communitydragon.org/latest/plugins/rcp-be-lol-game-data/global/vi_vn/v1/tftchampions.json"
    

    mock_get.assert_called_once_with(url)
    mock_response.raise_for_status.assert_called_once()
    if raise_exc:
        mock_response.json.assert_not_called()
    else:
        mock_response.json.assert_called_once()
        mock_save.assert_called_once_with(expected_data, os.path.join("/tmp", "tftchampions.json"))

    assert response_code == status_code


@pytest.mark.parametrize(
    "raise_exc, status_code, expected_data",
    [
        (None, 200, ["puuid1", "puuid2", "puuid3"]),
        (requests.HTTPError("Fail"), None, None)
    ]
)
def test_get_list_challenger(mocker, raise_exc, status_code, expected_data):
    path = "/tmp"
    server = "vn2"
    rank = "challenger"
    queue = "RANKED_TFT"
    headers = {"X-Riot-Token": "fake"}

    fake_response = {
        "entries": [
            {"puuid": "puuid1"},
            {"puuid": "puuid2"},
            {"puuid": "puuid3"}
        ]
    }
    
    mock_response = mocker.Mock()
    mock_response.status_code = None
    mock_response.return_value = None
    if raise_exc:
        mock_response.raise_for_status.side_effect = raise_exc
    else:
        mock_response.status_code = 200
        mock_response.json.return_value = fake_response

    mock_get = mocker.patch("utils.extract_data.requests.get", return_value=mock_response)
    mock_save = mocker.patch("utils.extract_data.save_to_json")

    response_code, list_player = get_list_challenger("/tmp", "vn2", "challenger", "RANKED_TFT", headers=headers)

    expected_url = f"https://{server}.api.riotgames.com/tft/league/v1/{rank}?queue={queue}"
    
    mock_get.assert_called_once_with(expected_url, headers=headers)
    mock_response.raise_for_status.assert_called_once()
    if raise_exc:
        mock_save.assert_not_called()
    else:
        mock_save.assert_called_once_with(fake_response, os.path.join(path, f"{server}_{rank}_players.json"))
    
    assert response_code == status_code
    assert list_player == expected_data


@pytest.mark.parametrize(
    "raise_exc, status_code, expected_data",
    [
        (None, 200, ["VN2_1", "VN2_2"]),
        (requests.HTTPError("Fail"), None, None)
    ] 
)
def test_get_player_match(mocker, raise_exc, status_code, expected_data):
    puuid = "puuid123"
    start_time = 1234567
    count = 20
    region = "vn2"
    headers = {"X-Riot-Token": "fake"}
    fake_response = ["VN2_1", "VN2_2"]

    mock_response = mocker.Mock()
    mock_response.status_code = None
    mock_response.raise_for_status.return_value = None
    if raise_exc:
        mock_response.raise_for_status.side_effect = raise_exc
    else:
        mock_response.status_code = 200
        mock_response.json.return_value = fake_response

    expected_url = f"https://{region}.api.riotgames.com/tft/match/v1/matches/by-puuid/{puuid}/ids?start=0&endTime={int(start_time)+86400}&startTime={int(start_time)}&count={count}"
    mock_get = mocker.patch("utils.extract_data.requests.get", return_value=mock_response)

    response_code, player_matches = get_player_match(puuid, start_time, count, region, headers=headers)

    mock_get.assert_called_once_with(expected_url, headers=headers)
    mock_response.raise_for_status.assert_called_once()
    if raise_exc:
        mock_response.json.assert_not_called()
    else:
        mock_response.json.assert_called_once()

    assert response_code == status_code
    assert player_matches == expected_data


@pytest.mark.parametrize(
    "raise_exc, status_code, expected_data",
    [
        (None, 200, {"a": 1}),
        (requests.HTTPError("Fail"), None, None)
    ]
)
def test_get_match_info(mocker, raise_exc, status_code, expected_data):
    match_id = "VN2_1234"
    region = "vn2"
    headers = {"X-Riot-Token": "fake"}
    fake_response = {"a": 1}

    mock_response = mocker.Mock()
    mock_response.status_code = None
    mock_response.raise_for_status.return_value = None
    if raise_exc:
        mock_response.raise_for_status.side_effect = raise_exc
    else:
        mock_response.status_code = 200
        mock_response.json.return_value = fake_response
    
    expected_url = f"https://{region}.api.riotgames.com/tft/match/v1/matches/{match_id}"
    mock_get = mocker.patch("utils.extract_data.requests.get", return_value=mock_response)

    response_code, match_info = get_match_info(match_id, region, headers=headers)
    mock_get.assert_called_once_with(expected_url, headers=headers)
    mock_response.raise_for_status.assert_called_once()
    if raise_exc:
        mock_response.json.assert_not_called()
    else:
        mock_response.json.assert_called_once()

    assert response_code == status_code
    assert match_info == expected_data


@pytest.mark.parametrize(
    "side_effect, expected_response, save_call_count",
    [
        ([(200, ["VN2_1"]), (200, ["VN2_2"])], {"VN2_1", "VN2_2"}, 2),
        ([(200, None), (200, ["VN2_1"])], {"VN2_1"}, 1),
        ([(200, None), (200, None)], set(), 0),
    ]
)
def test_get_all_match(mocker, side_effect, expected_response, save_call_count):
    region = "vn2"
    list_player = ["puuid1", "puuid2"]
    start_time = 123
    count = 20
    folder_path = "/tmp"
    headers = {"X-Riot-Token": "fake"}


    mock_sleep = mocker.patch("utils.extract_data.time.sleep")
    mock_get = mocker.patch("utils.extract_data.get_player_match", side_effect=side_effect)
    mock_save = mocker.patch("utils.extract_data.save_to_json")

    result = get_all_match(region, list_player, start_time, count, folder_path, headers=headers)

    assert result == expected_response
    assert mock_sleep.call_count == len(list_player)
    assert mock_get.call_count == len(list_player)
    assert mock_save.call_count == save_call_count

@pytest.mark.parametrize(
    "side_effect, save_call_count",
    [
        ([(200, {"a": 1}), (200, {"a": 2}), (200, {"b": 3})], 3),
        ([(200, {"a": 1}), (200, {"a": 2}), (200, None)], 2)
    ]
)
def test_get_all_match_info(mocker, side_effect, save_call_count):
    list_match = ["VN2_1", "VN2_2", "VN3_3"]
    region = "vn2"
    folder_path = "/tmp"
    headers = {"X-Riot-Token": "fake"}

    mock_sleep = mocker.patch("utils.extract_data.time.sleep")
    mock_get = mocker.patch("utils.extract_data.get_match_info", side_effect=side_effect)
    mock_save = mocker.patch("utils.extract_data.save_to_json")

    result = get_all_match_info(list_match, region, folder_path, headers=headers)

    assert mock_sleep.call_count == len(list_match)
    assert mock_get.call_count == len(list_match)
    assert mock_save.call_count == save_call_count