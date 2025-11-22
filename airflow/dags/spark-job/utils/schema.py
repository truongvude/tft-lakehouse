from pyspark.sql.types import *

raw_schema = StructType([
    StructField('info', StructType([
        StructField('endOfGameResult', StringType(), True), 
        StructField('gameCreation', LongType(), True), 
        StructField('gameId', LongType(), True), 
        StructField('game_datetime', LongType(), True), 
        StructField('game_length', DoubleType(), True), 
        StructField('game_version', StringType(), True), 
        StructField('mapId', LongType(), True), 
        StructField('participants', ArrayType(StructType([
        StructField('companion', StructType([
            StructField('content_ID', StringType(), True), 
            StructField('item_ID', LongType(), True), 
            StructField('skin_ID', LongType(), True), 
            StructField('species', StringType(), True)]), True), 
        StructField('gold_left', LongType(), True), 
        StructField('last_round', LongType(), True), 
        StructField('level', LongType(), True), 
        StructField('missions', StructType([
            StructField('PlayerScore2', LongType(), True)]), True), 
        StructField('partner_group_id', LongType(), True), 
        StructField('placement', LongType(), True), 
        StructField('players_eliminated', LongType(), True), 
        StructField('puuid', StringType(), True), 
        StructField('pve_score', LongType(), True), 
        StructField('pve_wonrun', BooleanType(), True), 
        StructField('riotIdGameName', StringType(), True), 
        StructField('riotIdTagline', StringType(), True), 
        StructField('time_eliminated', DoubleType(), True), 
        StructField('total_damage_to_players', LongType(), True), 
        StructField('traits', ArrayType(StructType([
            StructField('name', StringType(), True), 
            StructField('num_units', LongType(), True), 
            StructField('style', LongType(), True), 
            StructField('tier_current', LongType(), True), 
            StructField('tier_total', LongType(), True)]), True), True), 
        StructField('units', ArrayType(StructType([
            StructField('character_id', StringType(), True), 
            StructField('itemNames', ArrayType(StringType(), True), True), 
            StructField('name', StringType(), True), 
            StructField('rarity', LongType(), True), 
            StructField('tier', LongType(), True)]), True), True), 
        StructField('win', BooleanType(), True)]), True), True), 
        StructField('queueId', LongType(), True), 
        StructField('queue_id', LongType(), True), 
        StructField('tft_game_type', StringType(), True), 
        StructField('tft_set_core_name', StringType(), True), 
        StructField('tft_set_number', LongType(), True)]), True), 
    StructField('metadata', StructType([
        StructField('data_version', StringType(), True), 
        StructField('match_id', StringType(), True), 
        StructField('participants', ArrayType(StringType(), True), True)]), True)])

dim_companion_schema = StructType([
    StructField('TFTRarity', StringType(), True),
    StructField('itemId', LongType(), True), 
    StructField('level', LongType(), True), 
    StructField('loadoutsIcon', StringType(), True), 
    StructField('name', StringType(), True)])

dim_item_schema = StructType([ 
    StructField('name', StringType(), True), 
    StructField('nameId', StringType(), True), 
    StructField('squareIconPath', StringType(), True)])

dim_champion_schema = StructType([
    StructField('character_record', StructType([
        StructField('character_id', StringType(), True), 
        StructField('display_name', StringType(), True), 
        StructField('rarity', LongType(), True), 
        StructField('squareIconPath', StringType(), True), 
        StructField('traits', ArrayType(StructType([
            StructField('id', StringType(), True)]), True), True)]), True), 
    StructField('name', StringType(), True)])

dim_trait_schema = StructType([
    StructField('conditional_trait_sets', ArrayType(StructType([
        StructField('max_units', LongType(), True), 
        StructField('min_units', LongType(), True), 
        StructField('style_name', StringType(), True)]), True), True), 
    StructField('display_name', StringType(), True), 
    StructField('icon_path', StringType(), True), 
    StructField('set', StringType(), True), 
    StructField('trait_id', StringType(), True)])

match_info_schema = StructType([
    StructField('info', StructType([
        StructField('gameCreation', LongType(), True), 
        StructField('game_length', DoubleType(), True), 
        StructField('game_version', StringType(), True), 
        StructField('participants', ArrayType(StructType([
            StructField('companion', StructType([
                StructField('content_ID', StringType(), True), 
                StructField('item_ID', LongType(), True), 
                StructField('skin_ID', LongType(), True), 
                StructField('species', StringType(), True)]), True), 
            StructField('level', LongType(), True), 
            StructField('placement', LongType(), True), 
            StructField('riotIdGameName', StringType(), True), 
            StructField('riotIdTagline', StringType(), True), 
            StructField('time_eliminated', DoubleType(), True), 
            StructField('total_damage_to_players', LongType(), True), 
            StructField('traits', ArrayType(StructType([
                StructField('name', StringType(), True), 
                StructField('num_units', LongType(), True), 
                StructField('style', LongType(), True), 
                StructField('tier_current', LongType(), True), 
                StructField('tier_total', LongType(), True)]), True), True), 
            StructField('units', ArrayType(StructType([
                StructField('character_id', StringType(), True), 
                StructField('itemNames', ArrayType(StringType(), True), True), 
                StructField('tier', LongType(), True)]), True), True), 
            StructField('win', BooleanType(), True)]), True), True), 
        StructField('queue_id', LongType(), True), 
        StructField('tft_set_number', LongType(), True)]), True), 
    StructField('metadata', StructType([
        StructField('match_id', StringType(), True)]), True), 
    StructField('ingest_date', DateType(), True), 
    StructField('rank', StringType(), True)])