#####################################################
# Author: Bertrand Delvaux (2023)                   #
#                                                   #
# Script to populate ARC's Flood Explorer buffer    #
#                                                   #
#####################################################
from __future__ import annotations

import os
import shutil
import datetime as dt
import argparse

import pandas as pd
import numpy as np

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from geoserver.interface_modern import GeoServerClient

from constants.constants import DATA_FOLDER, RASTER_FOLDER, IMPACTS_FOLDER, EVENTS_FOLDER, LIST_COUNTRIES, \
    LIST_SUBFOLDERS_BUFFER, BUFFER_FOLDER, N_DAYS, N_DAYS_SINCE_LAST_THRESHOLD, TRIGGER_BAND_VALUE, COUNTRIES_FOLDER, HISTORICAL_STARTING_DATES, MAX_DAYS_MISSING_DATA

from utils.files import createFolderIfNotExists, createDataTreeStructure
from utils.date import increment_day
from utils.json import createJSONifNotExists, jsonFileToDict
from utils.event import initialize_event, set_ongoing_event, save_json_last_edit, update_event_to_jsons
from utils.tif import tifs_2_tif_depth, tif_2_array, reproject_and_maximize_tifs, merge_tifs
from utils.stats import array_2_stats
from utils.sftp import download_pipeline, generate_json_missing_data
from utils.csv2geojson import csv2geojson
from utils.string_format import colorize_text
from utils.dataframe import sum_list_dict
from utils.dataframe import find_maximum_values

from constants.constants import AGREEMENT_THRESHOLD

def clean_buffer_impacts(
        year: str,
        month: str,
        day: str,
        list_countries: list[str] = LIST_COUNTRIES,
        n_days: int = N_DAYS,
        geoserver: bool = False,
        geo_client: GeoServerClient | None = None,
) -> None:
    """
    Remove past files which are not day 0, i.e. depth maps whose file name rdYYYYMMDD and feYYYYMMDD are different
    :param year:
    :param month:
    :param day:
    :param list_countries:
    :param n_days:
    :return:
    """
    # Remove past files which are not day 0, i.e. depth maps whose file name rdYYYYMMDD and feYYYYMMDD are different
    for country in list_countries:

        # clean buffer folder
        path = os.path.join(DATA_FOLDER, country, RASTER_FOLDER, BUFFER_FOLDER)
        if os.path.exists(path):
            # depth maps copied into an event folder: their GeoServer layer is the event's day map, keep it
            event_maps = {f for _, _, files in os.walk(os.path.join(DATA_FOLDER, country, EVENTS_FOLDER)) for f in files}
            for file in os.listdir(path):
                try:
                    # extract the 8 characters of file name after 'rd' and after 'fe'
                    rd = file.split('rd')[1][:8]
                    fe = file.split('fe')[1][:8]

                    # get the latest date to keep
                    year_last, month_last, day_last = increment_day(year, month, day, -n_days)

                    if fe > rd or rd < f'{year_last}{month_last}{day_last}':
                        os.remove(os.path.join(path, file))
                        if geoserver and file not in event_maps:

                            delete_success = geo_client.delete_geotiff(
                                filename=os.path.join(path, file),
                            )

                            if delete_success:
                                print(f'\t\t\t\t⮑Removed \033[32m{file} \033[35mfrom geoserver\033[0m')
                except IndexError:
                    print(f'File {file} does not have the right format')

        # clean impacts folder
        path = os.path.join(DATA_FOLDER, country, IMPACTS_FOLDER)
        if os.path.exists(path):
            for file in os.listdir(path):
                # extract the 8 characters of file name after 'rd'
                rd = file.split('rd')[1][:8]

                # get the latest date to keep
                year_last, month_last, day_last = increment_day(year, month, day, -n_days)

                if rd < f'{year_last}{month_last}{day_last}':
                    os.remove(os.path.join(path, file))


def process_files_include_exclude(
        include_str_list: list[str],
        exclude_str_list: list[str],
        buffer_path: str,
        postfix: str = '_depth.tif',
        n_bands: int = 211,
        threshold: float = AGREEMENT_THRESHOLD,
        to_epsg_3857: bool = True,
        geoserver: bool = False,
        geo_client: GeoServerClient | None = None,
) -> tuple[bool, bool, tuple, int]:
    """
    Process files in buffer folder
    :param include_str_list:
    :param exclude_str_list:
    :param buffer_path:
    :param postfix:
    :param n_bands:
    :param threshold:
    :return:
    """

    # get list of files
    list_files = [tif for tif in os.listdir(buffer_path) if
                  all(include_str in tif for include_str in include_str_list) and include_str_list and not any(
                      exclude_str in tif for exclude_str in exclude_str_list)]

    # check if list is empty
    if len(list_files) == 0:
        raise ValueError(f'No files found in buffer folder containing {", ".join(include_str_list)}')

    # process depth map
    raster_depth_file, empty, bbox, max_band_value = tifs_2_tif_depth(
        folder_path=buffer_path,
        tifs_list=list_files,
        postfix=postfix,
        n_bands=n_bands,
        threshold=threshold,
        to_epsg_3857=to_epsg_3857,
    )

    success = True

    # remove files from temp folder
    for file in list_files:
        os.remove(os.path.join(buffer_path, file))

    # upload to geoserver
    upload_success = False
    if geoserver:

        # Upload the file physically over the network and apply the style
        upload_success = geo_client.upload_geotiff(
            path_file=raster_depth_file,
            sld_name="flood_depth_jba",
            is_external=False  # Set to True ONLY if GeoServer shares your filesystem
        )

    print(f'\t\t\t\tCreated depth map\033[35m{" (uploaded to geoserver)" if geoserver and upload_success else ""}\033[0m: \033[32m{raster_depth_file}\033[0m ', end='')

    return success, empty, bbox, max_band_value


def run_new_event_definition(country: str, buffer_path: str, year: str, month: str, day: str, scenario: str) -> None:
    """
    Feed the day-0 depth map to the new event definition (events/). Never interrupts the legacy pipeline.
    """
    try:
        from events.runner import update_from_depth_tif
        tag = f'fe{year}{month}{day}T0000Z_rd{year}{month}{day}'
        depth = [f for f in os.listdir(buffer_path) if tag in f and f.endswith('depth.tif')]
        if not depth:
            print(f'\t\t\t\033[33m[events v2] no day-0 depth map found for {tag}\033[0m')
            return
        update_from_depth_tif(country, f'{year}{month}{day}', os.path.join(buffer_path, sorted(depth)[-1]), scenario)
    except Exception as e:  # the new definition must never break the legacy pipeline
        print(f'\t\t\t\033[31m[events v2] failed: {type(e).__name__}: {e}\033[0m')


def process_pipeline(
        start_date: str = None,
        end_date: str = None,
        n_days: int = N_DAYS,
        n_days_since_last_threshold: int = N_DAYS_SINCE_LAST_THRESHOLD,
        list_countries: list[str] = LIST_COUNTRIES,
        to_epsg_3857: bool = True,
        threshold: float = AGREEMENT_THRESHOLD,
        geoserver: bool = False,
        geo_client: GeoServerClient | None = None,
        trigger_band_value: int = TRIGGER_BAND_VALUE,
        event_definition: str = 'legacy',
) -> None:
    """
    Process pipeline
    :param start_date:
    :param end_date:
    :param n_days:
    :param n_days_since_last_threshold:
    :param list_countries:
    :param to_epsg_3857:
    :param threshold:
    :param geoserver:
    :param username:
    :param password:
    :param server:
    :param trigger_band_value:
    :return:
    """

    # Make sure that the data tree structure exists
    createDataTreeStructure()

    # Get start and end dates
    if start_date is None:
        start_date = dt.datetime.now().strftime('%Y_%m_%d')
    if end_date is None:
        end_date = dt.datetime.now().strftime('%Y_%m_%d')

    # Get year, month, day from start_date
    year, month, day = start_date.split('_')

    # Get year, month, day from end_date
    year_end, month_end, day_end = end_date.split('_')

    # Loop over days between start_date and end_date
    while (dt.datetime(int(year_end), int(month_end), int(day_end)) - dt.datetime(int(year), int(month),
                                                                                  int(day))).days >= 0:

        # loop over countries
        for country in list_countries:

            print(f'Processing data for {country}...')

            # Initialize JSON country file

            # json file for country
            json_path_country = os.path.join(DATA_FOLDER, country)
            json_file_country = f'{country}.json'

            # initialize event for country
            dict_country = initialize_event(
                json_path=json_path_country,
                json_file=json_file_country,
                json_dict_update={
                    'total_events_country': 0,
                    'total_days_country': 0,
                    'peak_year': {},
                    'year_by_year': {}
                }
            )

            # loop over sub-folders (impacts, raster, etc.)
            for sub_folder in LIST_SUBFOLDERS_BUFFER:
                print(f'\tProcessing {sub_folder} data...')

                if sub_folder == IMPACTS_FOLDER:
                    folder_path = os.path.join(DATA_FOLDER, country, sub_folder)
                    csv_files = [os.path.join(folder_path, f) for f in os.listdir(folder_path) if
                                f'rd{year}{month}{day}' in f and f.endswith('.csv') and not f.endswith(
                                    '_processed.csv')]
                    economic_data_available = False
                    for csv_file in csv_files:
                        print(f'\t\tProcessing {csv_file} ... ', end='')
                        if 'population' in csv_file:
                            merged_population_adm0, merged_population_adm1, merged_population_adm2, df_grouped_population = csv2geojson(
                                csv_file=csv_file,
                                shp_file=os.path.join(COUNTRIES_FOLDER, f'{country}_adm_shapefile.zip'),
                                output_file=csv_file.replace('.csv', '.geojson'),
                                to_epsg_3857=to_epsg_3857,
                            )
                            print()
                        elif 'economic' in csv_file:
                            merged_economic_adm0, merged_economic_adm1, merged_economic_adm2, df_grouped_economic = csv2geojson(
                                csv_file=csv_file,
                                shp_file=os.path.join(COUNTRIES_FOLDER, f'{country}_adm_shapefile.zip'),
                                output_file=csv_file.replace('.csv', '.geojson'),
                                to_epsg_3857=to_epsg_3857,
                            )
                            economic_data_available = True
                        else:
                            raise ValueError('Unknown impact type')
                        print(f'\033[32m' + '✔' + '\033[0m')

                elif sub_folder == RASTER_FOLDER:
                    tmp_path = os.path.join(DATA_FOLDER, country, sub_folder, BUFFER_FOLDER)
                    createFolderIfNotExists(tmp_path)

                    for i_day in range(0, n_days):
                        year_n, month_n, day_n = increment_day(year, month, day, i_day)

                        # print day
                        print(f'\t\tProcessing \033[1mday {i_day}\033[0m : ({year_n}-{month_n}-{day_n}) ... ')

                        # create depth map
                        success, empty, bbox, max_band_value = process_files_include_exclude(
                            include_str_list=[f'fe{year_n}{month_n}{day_n}', f'rd{year}{month}{day}'],
                            exclude_str_list=['Agreement', '_depth'],
                            buffer_path=tmp_path,
                            postfix=f'_{n_days_since_last_threshold}d_depth.tif',
                            n_bands=211,
                            threshold=threshold,
                            to_epsg_3857=to_epsg_3857,
                            geo_client=geo_client,
                            geoserver=geoserver,
                        )

                        # above threshold
                        above_threshold = max_band_value >= trigger_band_value

                        # new flood event definition (runs alongside the legacy logic, see events/)
                        if i_day == 0 and event_definition != 'legacy':
                            run_new_event_definition(country, tmp_path, year, month, day, event_definition)

                        if success:
                            print(f'(\033[1mday {i_day}\033[0m)')
                        else:
                            print(f'\t\t\033[31mCould not create depth map for day \033[1m{i_day}\033[0m')

                        # for day 0, check if empty (no depth map)
                        if i_day == 0:

                            # Initialize JSON year file
                            # json file for year
                            json_path_year = os.path.join(DATA_FOLDER, country, EVENTS_FOLDER, year_n)
                            json_file_year = f'{country}_{year_n}.json'

                            # initialize event for year
                            dict_year = initialize_event(
                                json_path=json_path_year,
                                json_file=json_file_year,
                                json_dict_update={
                                    'total_events_year': 0,
                                    'total_days_year': 0,
                                    'peak_event': {},
                                    'event_by_event': {}
                                }
                            )

                            # Make sure that in case of an ongoing event, the dict_event is being copied continuously to the year it started
                            if dict_country['ongoing']:
                                # get the json year of the ongoing event
                                year_ongoing = dict_country['ongoing_event_year']
                                month_ongoing = dict_country['ongoing_event_month']
                                day_ongoing = dict_country['ongoing_event_day']

                                # get the json year of the ongoing event
                                json_path_year = os.path.join(DATA_FOLDER, country, EVENTS_FOLDER, year_ongoing)
                                json_file_year = f'{country}_{year_ongoing}.json'
                                dict_year = jsonFileToDict(json_path_year, json_file_year)

                            # check if empty:
                            print('\t\t\tNot empty? ', end='')

                            if empty:
                                print('\033[31m' + '✘' + '\033[0m')
                            else:
                                print('\033[32m' + '✔' + '\033[0m')

                            # check if above threshold
                            threshold_comparison = '≥' if above_threshold else '<'
                            print('\t\t\tAbove band threshold?' + f' ({max_band_value} {threshold_comparison} {trigger_band_value}) ', end='')

                            #TODO:
                            # If not above threshold:
                            #    if ongoing event exists:
                            #        if 'number_of_days_since_last_threshold' >= n_days_since_last_threshold:
                            #           close ongoing event:
                            #               copy 'tmp' event to 'ongoing' event
                            #               delete 'tmp' event
                            #        else:
                            #           if 'tmp' event does not exist:
                            #              create 'tmp' event as a copy of 'ongoing' event
                            #           else:
                            #              update 'tmp' event

                            # Not above threshold
                            if not(above_threshold):
                                print('\033[31m' + '✘' + '\033[0m')

                                # check if ongoing event exists
                                print('\t\t\tOngoing event? ', end='')
                                if dict_country['ongoing']:
                                    print('\033[32m' + '✔' + '\033[0m')

                                    # get the json year of the ongoing event
                                    year_ongoing = dict_country['ongoing_event_year']
                                    month_ongoing = dict_country['ongoing_event_month']
                                    day_ongoing = dict_country['ongoing_event_day']

                                    # get the json year of the ongoing event
                                    json_path_year = os.path.join(DATA_FOLDER, country, EVENTS_FOLDER, year_ongoing)
                                    json_file_year = f'{country}_{year_ongoing}.json'
                                    dict_year = jsonFileToDict(json_path_year, json_file_year)

                                    # get the json event of the ongoing event
                                    json_path_event = os.path.join(DATA_FOLDER, country, EVENTS_FOLDER,
                                                                   year_ongoing, month_ongoing, day_ongoing)
                                    json_file_event = f'{year_ongoing}_{month_ongoing}_{day_ongoing}.json'
                                    dict_event = jsonFileToDict(json_path_event, json_file_event)

                                    # get 'ongoing' and 'tmp' event files
                                    ongoing_event_file = os.path.join(json_path_event, json_file_event)
                                    tmp_event_file = ongoing_event_file.replace('.json', '_tmp.json')

                                    # only close the event if the last above threshold day happened more than n days ago
                                    if dict_event['number_of_days_since_last_threshold'] >= n_days_since_last_threshold:

                                        #TODO: copy temporary json event file

                                        shutil.copy(tmp_event_file, ongoing_event_file)
                                        os.remove(tmp_event_file)

                                        # load json event file
                                        # dict_event = jsonFileToDict(json_path_event, json_file_event)

                                        # close ongoing event
                                        print(
                                            f'\t\t\t\t\033[95mClosing ongoing event that started on {year_ongoing:04}_{month_ongoing:02}_{day_ongoing:02}... \033[0m')
                                        dict_event = set_ongoing_event(
                                            json_path_event,
                                            json_file_event,
                                            ongoing=False,
                                            ongoing_year=year_ongoing,
                                            ongoing_month=month_ongoing,
                                            ongoing_day=day_ongoing
                                        )

                                        dict_country = set_ongoing_event(json_path_country, json_file_country, False)
                                        dict_year = set_ongoing_event(json_path_year, json_file_year, False)

                                        update_event_to_jsons(
                                            event=(json_path_event, json_file_event, dict_event),
                                            year=(json_path_year, json_file_year, dict_year),
                                            country=(json_path_country, json_file_country, dict_country)
                                        )

                                    else:

                                        if not os.path.exists(tmp_event_file):
                                            print(f'\t\t\t\t\033[95mCreating temporary json file for the ongoing event that started on {year_ongoing:04}_{month_ongoing:02}_{day_ongoing:02}... \033[0m')
                                            shutil.copy(ongoing_event_file,tmp_event_file)

                                        # # Check if there is a temporary json file for the event
                                        # if not os.path.exists(os.path.join(DATA_FOLDER, country, EVENTS_FOLDER, year_ongoing, month_ongoing, day_ongoing, f'{year_ongoing}_{month_ongoing}_{day_ongoing}_temp.json')):
                                        #     # if there isn't, copy the original json file and load it
                                        #     shutil.copy(
                                        #         os.path.join(json_path_event, json_file_event),
                                        #         os.path.join(json_path_event, json_file_event).replace('.json', '_temp.json'),
                                        #     )

                                        dict_event = jsonFileToDict(json_path_event, json_file_event)

                                        print(f'\t\t\t\t\033[95mIncrementing the number of days since last day above threshold \033[0m')
                                        dict_event["number_of_days_since_last_threshold"] += 1

                                        # print number of days since last day above threshold
                                        print(
                                            f'\t\t\t\t\033[95mNumber of days since last day above threshold: {dict_event["number_of_days_since_last_threshold"]}\033[0m')

                                        update_event_to_jsons(
                                            event=(json_path_event, json_file_event, dict_event),
                                            year=(json_path_year, json_file_year, dict_year),
                                            country=(json_path_country, json_file_country, dict_country)
                                        )

                                else:
                                    print('\033[31m' + '✘' + '\033[0m')

                            # Above threshold
                            else:
                                print('\033[32m' + '✔' + '\033[0m')

                                # check if ongoing event exists
                                print('\t\t\tOngoing event? ', end='')

                                if dict_country['ongoing']:
                                    print('\033[32m' + '✔' + '\033[0m')

                                else:
                                    print('\033[31m' + '✘' + '\033[0m')

                                    # create new event
                                    print(
                                        f'\t\t\t\t\033[95mOpening new event on {year_n:04}_{month_n:02}_{day_n:02}... \033[0m')

                                    # json file for event
                                    json_path_event = os.path.join(DATA_FOLDER, country, EVENTS_FOLDER, year_n,
                                                                   f'{month_n:02}',
                                                                   f'{day_n:02}')
                                    json_file_event = f'{year_n}_{month_n:02}_{day_n:02}.json'

                                    # initialize event
                                    dict_event = initialize_event(
                                        json_path=json_path_event,
                                        json_file=json_file_event,
                                        json_dict_update={
                                            # 'ongoing': True,
                                            'start_date': f'{year_n:04}_{month_n:02}_{day_n:02}',
                                            'total_days_event': 0,
                                            'last_day_above_threshold': 0,
                                            'day_by_day': [],  # TODO: add the first day
                                            # 'stats': {}, #TODO: initialize with the stats of the first day
                                            'peak_flood': None,
                                            'peak_population': None,
                                            'peak_losses': None,
                                            'adm0_max': None,
                                            'adm1_max': None,
                                            'adm2_max': None,
                                            # TODO: peak day is the day with the highest stats, so the day of the creation, then the day with the highest stats
                                        },
                                        ongoing_year=year_n,
                                        ongoing_month=month_n,
                                        ongoing_day=day_n
                                    )

                                    # set ongoing event in country and year jsons
                                    dict_country = set_ongoing_event(
                                        json_path=json_path_country,
                                        json_file=json_file_country,
                                        ongoing=True,
                                        ongoing_year=year_n,
                                        ongoing_month=month_n,
                                        ongoing_day=day_n
                                    )

                                    dict_year = set_ongoing_event(
                                        json_path=json_path_year,
                                        json_file=json_file_year,
                                        ongoing=True,
                                        ongoing_year=year_n,
                                        ongoing_month=month_n,
                                        ongoing_day=day_n
                                    )

                                ### Update ongoing event and copy files

                                # get the json year of the ongoing event
                                year_ongoing = dict_country['ongoing_event_year']
                                month_ongoing = dict_country['ongoing_event_month']
                                day_ongoing = dict_country['ongoing_event_day']

                                # print(f'\t\t\t\tOngoing event: {year_ongoing:04}_{month_ongoing:02}_{day_ongoing:02}')

                                # get the json event of the ongoing event
                                json_path_event = os.path.join(DATA_FOLDER, country, EVENTS_FOLDER,
                                                               year_ongoing, month_ongoing, day_ongoing)
                                json_file_event = f'{year_ongoing}_{month_ongoing}_{day_ongoing}.json'
                                dict_event = jsonFileToDict(json_path_event, json_file_event)

                                # get 'ongoing' and 'tmp' event files
                                ongoing_event_file = os.path.join(json_path_event, json_file_event)
                                tmp_event_file = ongoing_event_file.replace('.json', '_tmp.json')

                                # remove the temporary json file if it exists
                                if os.path.exists(tmp_event_file):
                                    os.remove(tmp_event_file)

                                ## Copy files

                                # copy the depth file
                                depth_file_buffer = \
                                    [os.path.join(DATA_FOLDER, country, RASTER_FOLDER, BUFFER_FOLDER, f) for f in
                                     os.listdir(os.path.join(DATA_FOLDER, country, RASTER_FOLDER, BUFFER_FOLDER)) if
                                     f'rd{year}{month}{day}' in f and 'depth.tif' in f][0]
                                depth_file = os.path.join(json_path_event, os.path.basename(depth_file_buffer))
                                shutil.copy(depth_file_buffer, depth_file)
                                print(f'\t\t\t\t\033[34mCopied {os.path.basename(depth_file)}... \033[0m')

                                # if a file named f'{year_ongoing}_{month_ongoing}_{day_ongoing}_max_depth.tif' does not exists, copy the only depth file and rename it, if not, call reproject_and_maximize_tifs with the two files
                                max_depth_file = os.path.join(json_path_event, f'{country}_{year_ongoing}_{month_ongoing}_{day_ongoing}_max_depth.tif')
                                if not os.path.exists(max_depth_file):
                                    shutil.copy(depth_file, max_depth_file)
                                    bbox_max = bbox
                                    print(f'\t\t\t\t\033[34mCreated {os.path.basename(max_depth_file)}... \033[0m')
                                else:
                                    # reproject and maximize the two raster files
                                    #bbox_max = reproject_and_maximize_tifs(tifs_list=[max_depth_file, depth_file], output_file=max_depth_file)
                                    bbox_max = merge_tifs(tifs_list=[max_depth_file, depth_file], output_file=max_depth_file)
                                    print(f'\t\t\t\t\033[34mUpdated {os.path.basename(max_depth_file)}... \033[0m')

                                if geoserver:

                                    # Upload the file physically over the network and apply the style
                                    upload_success = geo_client.upload_geotiff(
                                        path_file=max_depth_file,
                                        sld_name="flood_depth_jba",
                                        is_external=False  # Set to True ONLY if GeoServer shares your filesystem
                                    )

                                    print(f'\t\t\t\t\t\033[34m⮑\033[35m{" (uploaded to geoserver)" if geoserver and upload_success else ""}\033[0m: \033[32m{max_depth_file}\033[0m ')

                                # copy the impact files of the current run date only
                                impact_files = [os.path.join(DATA_FOLDER, country, IMPACTS_FOLDER, f) for f in
                                                os.listdir(os.path.join(DATA_FOLDER, country, IMPACTS_FOLDER)) if
                                                f'rd{year}{month}{day}' in f and f.endswith(('.csv', '.geojson', '.tif'))]
                                for impact_file in impact_files:
                                    shutil.copy(impact_file,
                                                os.path.join(json_path_event, os.path.basename(impact_file)))
                                    print(f'\t\t\t\t\033[34mCopied {os.path.basename(impact_file)}... \033[0m')

                                # update ongoing event
                                print('\t\t\tUpdating ongoing event... ')
                                # update the json event of the ongoing event

                                # open the raster file
                                array, meta = tif_2_array(depth_file)
                                # get the stats
                                stats = array_2_stats(
                                    array=array,
                                    pixel_size_x_m=meta['transform'].a,
                                    pixel_size_y_m=meta['transform'].e
                                )

                                # adm breakdown
                                adm0 = merged_population_adm0.to_dict(orient='records')
                                adm1 = merged_population_adm1.to_dict(orient='records')
                                adm2 = merged_population_adm2.to_dict(orient='records')

                                if economic_data_available:
                                    # economic adm breakdown
                                    adm0_eco = merged_economic_adm0.to_dict(orient='records')
                                    adm1_eco = merged_economic_adm1.to_dict(orient='records')
                                    adm2_eco = merged_economic_adm2.to_dict(orient='records')

                                # update the json event of the ongoing event
                                dict_event['total_days_event'] += 1
                                dict_event['number_of_days_since_last_threshold'] = 0
                                dict_event['max_depth_file'] = os.path.basename(max_depth_file)

                                day_stats = {
                                    'day': dict_event['total_days_event'],
                                    'map': os.path.basename(depth_file),
                                    'bbox': bbox,
                                    'stats': stats,
                                    'adm0': adm0,
                                    'adm1': adm1,
                                    'adm2': adm2,
                                    'economic_data_available': economic_data_available,
                                }

                                if economic_data_available:
                                    day_stats['adm0_eco'] = adm0_eco
                                    day_stats['adm1_eco'] = adm1_eco
                                    day_stats['adm2_eco'] = adm2_eco

                                dict_event['day_by_day'].append(day_stats)
                                dict_event['bbox_max'] = bbox_max

                                if dict_event['total_days_event'] == 1:
                                    dict_event['peak_flood'] = {
                                        'day': dict_event['total_days_event'],
                                        'stats': stats
                                    }
                                    dict_event['peak_population'] = {
                                        'day': dict_event['total_days_event'],
                                        'population': merged_population_adm0.to_dict(orient='records')
                                    }
                                    if economic_data_available:
                                        dict_event['peak_economic'] = {
                                            'day': dict_event['total_days_event'],
                                            'economic': merged_economic_adm0.to_dict(orient='records')
                                        }
                                    dict_event['stats'] = stats
                                    dict_event['adm0_max'] = merged_population_adm0.to_dict(orient='records')
                                    dict_event['adm1_max'] = merged_population_adm1.to_dict(orient='records')
                                    dict_event['adm2_max'] = merged_population_adm2.to_dict(orient='records')
                                    dict_event['population_max'] = df_grouped_population.to_dict(orient='records')
                                    dict_event['population_total'] = [{key: int(value)} for key, value in pd.DataFrame.from_records(dict_event['population_max']).sum().items() if key != 'admin_code']
                                    if economic_data_available:
                                        dict_event['adm0_eco_max'] = merged_economic_adm0.to_dict(orient='records')
                                        dict_event['adm1_eco_max'] = merged_economic_adm1.to_dict(orient='records')
                                        dict_event['adm2_eco_max'] = merged_economic_adm2.to_dict(orient='records')
                                        dict_event['economic_max'] = df_grouped_economic.to_dict(orient='records')
                                        dict_event['economic_total'] = [{key: int(value)} for key, value in pd.DataFrame.from_records(dict_event['economic_max']).sum().items() if key != 'admin_code']
                                else:
                                    # update the stats of the event: take the maximum value of each stat
                                    for stat in dict_event['stats']:
                                        dict_event['stats'][stat] = max(dict_event['stats'][stat], stats[stat])
                                    # dict_event['stats'] = {**dict_event['stats'],
                                    # **stats}
                                    if stats['severity_index_1m'] > dict_event['stats']['severity_index_1m']:
                                        dict_event['peak_flood'] = {
                                            'day': dict_event['total_days_event'],
                                            'stats': stats
                                        }
                                        dict_event['stats']['severity_index_1m'] = stats['severity_index_1m']
                                    # if the sum of the numerical values of adm0 is greater than the previous peak
                                    if sum_list_dict(adm0) > sum_list_dict(dict_event['peak_population']['population']) : #TODO!!!!!!!
                                        dict_event['peak_population'] = {
                                            'day': dict_event['total_days_event'],
                                            'population': adm0
                                        }


                                    dict_event['adm0_max'] = find_maximum_values(merged_population_adm0, pd.DataFrame.from_records(dict_event['adm0_max'])).to_dict(orient='records')
                                    dict_event['adm1_max'] = find_maximum_values(merged_population_adm1, pd.DataFrame.from_records(dict_event['adm1_max'])).to_dict(orient='records')
                                    dict_event['adm2_max'] = find_maximum_values(merged_population_adm2, pd.DataFrame.from_records(dict_event['adm2_max'])).to_dict(orient='records')
                                    dict_event['population_max'] = find_maximum_values(df_grouped_population, pd.DataFrame.from_records(dict_event['population_max'])).to_dict(orient='records')
                                    dict_event['population_total'] = [{key: int(value)} for key, value in pd.DataFrame.from_records(dict_event['peak_population']['population']).sum().items() if key != 'ADM0_NAME']
                                    # dict_event['population_total'] = [{key: int(value)} for key, value in pd.DataFrame.from_records(dict_event['population_max']).sum().items() if key != 'admin_code']

                                    if economic_data_available:
                                        if 'adm0_eco_max' not in dict_event.keys():
                                            dict_event['adm0_eco_max'] = merged_economic_adm0.to_dict(orient='records')
                                            dict_event['adm1_eco_max'] = merged_economic_adm1.to_dict(orient='records')
                                            dict_event['adm2_eco_max'] = merged_economic_adm2.to_dict(orient='records')
                                            dict_event['economic_max'] = df_grouped_economic.to_dict(orient='records')
                                        else:
                                            dict_event['adm0_eco_max'] = find_maximum_values(merged_economic_adm0, pd.DataFrame.from_records(dict_event['adm0_eco_max'])).to_dict(orient='records')
                                            dict_event['adm1_eco_max'] = find_maximum_values(merged_economic_adm1, pd.DataFrame.from_records(dict_event['adm1_eco_max'])).to_dict(orient='records')
                                            dict_event['adm2_eco_max'] = find_maximum_values(merged_economic_adm2, pd.DataFrame.from_records(dict_event['adm2_eco_max'])).to_dict(orient='records')
                                            dict_event['economic_max'] = find_maximum_values(df_grouped_economic, pd.DataFrame.from_records(dict_event['economic_max'])).to_dict(orient='records')
                                        dict_event['economic_total'] = [{key: int(value)} for key, value in pd.DataFrame.from_records(dict_event['adm0_eco_max']).sum().items() if key != 'ADM0_NAME']
                                        # dict_event['economic_total'] = [{key: int(value)} for key, value in pd.DataFrame.from_records(dict_event['economic_max']).sum().items() if key != 'admin_code']

                                update_event_to_jsons(
                                    event=(json_path_event, json_file_event, dict_event),
                                    year=(json_path_year, json_file_year, dict_year),
                                    country=(json_path_country, json_file_country, dict_country)
                                )

        # increment day
        year, month, day = increment_day(year, month, day, 1)

    # clean buffer
    print('\t\t\tCleaning buffer...')
    clean_buffer_impacts(
        year=year,
        month=month,
        day=day,
        list_countries=list_countries,
        n_days=n_days,
        geoserver=geoserver,
        geo_client=geo_client,
    )

def process_pipeline_historic(
        start_date: str = None,
        end_date: str = None,
        max_days_missing_data: int = MAX_DAYS_MISSING_DATA,
        n_days_since_last_threshold: int = N_DAYS_SINCE_LAST_THRESHOLD,
        threshold: float = AGREEMENT_THRESHOLD,
        list_countries: list[str] = LIST_COUNTRIES,
        to_epsg_3857: bool = True,
        geoserver: bool = False,
        geo_client: GeoServerClient | None = None,
        depth_band_trigger: int = 5,
        event_definition: str = 'legacy',
) -> None:
    """
    Process the next day of historic data, for each country
    :param start_date: first day to process. Days up to the latest one in latest_date.json are never redone
    :param end_date: last day allowed (no limit if None)
    :param n_days:
    :param list_countries:
    :param to_epsg_3857:
    :return:
    """

    n_days = 1  # so that the pipeline does not keep forecasts from the past

    for country in list_countries:
        # try:
        json_path = os.path.join(DATA_FOLDER, country)
        json_file = 'latest_date.json'
        path_latest_date = os.path.join(DATA_FOLDER, country, 'latest_date.json')

        json_dict = createJSONifNotExists(
            json_path=json_path,
            json_file=json_file,
            json_dict={'latest_date': []}
        )

        if json_dict['latest_date'] == []:
            print(f'\n\033[95mNo files in buffer folder\033[0m')

            # first date of data collection from JBA's sftp, unless a start date is given
            run_date = start_date or HISTORICAL_STARTING_DATES[country]

        else:

            latest_date = json_dict['latest_date'][0]
            print(f'\n\033[95mLatest date in buffer folder: {latest_date}\033[0m')

            # run the pipeline from the next day, for 1 day and 1 day of forecast (n_days=1)
            run_date = '_'.join(increment_day(*latest_date.split('_'), 1))

            # a later start date skips days; an earlier one is ignored (a day processed twice is counted twice)
            if start_date is not None and start_date > run_date:
                print(colorize_text(f'Skipping from {run_date} to {start_date} (start date)', 'red'))
                run_date = start_date

        days_missing_data = 0

        while days_missing_data <= max_days_missing_data and (end_date is None or run_date <= end_date):
            # pipeline to download data
            try:
                download_pipeline(start_date=run_date, end_date=run_date, n_days=n_days,
                                  list_countries=[country], include_str='ens00')  # according to JBA, the first day of forecast, all ensembles are the same
                break
            except FileNotFoundError:
                print(f'{colorize_text("No data available for this date", "red")}')

                # check if ongoing event
                # json file for country
                json_path_country = os.path.join(DATA_FOLDER, country)
                json_file_country = f'{country}.json'

                # check if json file exists
                if os.path.exists(os.path.join(json_path_country, json_file_country)):
                    # load json file into dict
                    with open(os.path.join(json_path_country, json_file_country), 'r') as f:
                        json_dict_country = jsonFileToDict(json_path_country, json_file_country)
                        #TODO: uncomment this if you want to exit whenever there is missing data within an ongoing event
                        # if json_dict_country['ongoing'] == True:
                        #     error_message = f'Missing data during an ongoing event. Please check the data for {country} and try again.'
                        #     print(f'{colorize_text(error_message, "red")}')
                        #     exit()

                days_missing_data += 1
                run_date = '_'.join(increment_day(*run_date.split('_'), 1))
                json_dict['latest_date'].insert(0, "missing_data")

        if days_missing_data > max_days_missing_data:
            error_message = f'Failed to process pipeline because no data available for the last {max_days_missing_data} days'
            print(f'{colorize_text(error_message, "red")}')
            exit()

        if end_date is not None and run_date > end_date:
            print(f'No day left to process for {country} up to {end_date}')
            continue

        # pipeline to process data
        process_pipeline(
            start_date=run_date,
            end_date=run_date,
            n_days=n_days,
            n_days_since_last_threshold=n_days_since_last_threshold,
            threshold=threshold,
            list_countries=[country],
            geoserver=geoserver,
            geo_client=geo_client,
            trigger_band_value=depth_band_trigger,
            event_definition=event_definition,
        )

        # update json latest date
        json_dict['latest_date'].insert(0, run_date)

        # update json last edited
        json_dict = save_json_last_edit(
            json_path=json_path,
            json_file=json_file,
            json_dict=json_dict
        )
        # except:
        # print(f'{colorize_text("Error in historic data", "red")}')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Populate the buffer folder with the latest data from JBA\'s server')
    parser.add_argument('-n', '--n_days', help='Number of days of forecast to populate', type=int, default=11)
    parser.add_argument('-s', '--start_date', help='Start date (YYYY_MM_DD)', type=str, default=None)
    parser.add_argument('-e', '--end_date', help='End date (YYYY_MM_DD)', type=str, default=None)
    parser.add_argument('-c', '--list_countries', help='List of countries to populate', type=str, nargs='+',
                        default=LIST_COUNTRIES)
    parser.add_argument('-hist', '--historic', help='Run historic data', action='store_true', default=False)
    parser.add_argument('-to_now', '--to_now', help='Run historic data to now', action='store_true', default=False)
    parser.add_argument('-g', '--geoserver', help='Update geoserver', action='store_true', default=False)
    parser.add_argument('-gv', '--geoserver_version', help='GeoServer API version (legacy or modern)',
                        type=str, choices=['modern'], default='modern')
    parser.add_argument('-u', '--username', help='Geoserver username', type=str, default=None)
    parser.add_argument('-p', '--password', help='Geoserver password', type=str, default=None)
    parser.add_argument('-server', '--server', help='Geoserver server', type=str, default='http://localhost:8080/geoserver/')
    parser.add_argument('-d', '--depth_band_trigger', help='Depth band trigger', type=int, default=TRIGGER_BAND_VALUE)
    parser.add_argument('-t', '--n_days_since_last_threshold', help='Number of days since last threshold', type=int, default=N_DAYS_SINCE_LAST_THRESHOLD)
    parser.add_argument('-at', '--agreement_threshold', help='Agreement threshold', type=float, default=AGREEMENT_THRESHOLD)
    parser.add_argument('-m', '--max_days_missing_data', help='Max days missing data', type=int, default=MAX_DAYS_MISSING_DATA)
    parser.add_argument('-ed', '--event_definition', help='Flood event definition: legacy (country-level, default) '
                        'or a scenario of the new definition (A=basin, B=0.25 deg, C=basin then 0.25 deg, D=rain), '
                        'computed in addition to legacy and written to data_events_v2/', type=str, default='legacy',
                        choices=['legacy', 'A', 'B', 'C', 'D'])
    parser.add_argument('--missing_data', help='Generate JSON with missing data information', type=str, default=None)
    args = parser.parse_args()

    geo_client = None

    if args.geoserver:
        if args.geoserver_version == 'modern':

            username = args.username
            password = args.password
            server = args.server

            if args.username is None:
                username = os.environ.get('GEOSERVER_USERNAME')
                if username is None:
                    raise Exception('Geoserver username not provided')
            if args.password is None:
                password = os.environ.get('GEOSERVER_PASSWORD')
                if password is None:
                    raise Exception('Geoserver password not provided')

            from geoserver.interface_modern import GeoServerClient

            # Initialize the client once
            geo_client = GeoServerClient(
                server_url=server,
                username=username,
                password=password,
            )
        else:
            raise ValueError(
                f"Geoserver version '{args.geoserver_version}' was not recognized. Expected 'modern'.")

    if args.missing_data is not None:
        generate_json_missing_data(json_file_path=args.missing_data)
        exit()


    if not args.historic:
        process_pipeline(
            start_date=args.start_date,
            end_date=args.end_date,
            n_days=args.n_days,
            n_days_since_last_threshold=args.n_days_since_last_threshold,
            threshold=args.agreement_threshold,
            list_countries=args.list_countries,
            geoserver=args.geoserver,
            geo_client=geo_client,
            trigger_band_value=args.depth_band_trigger,
            event_definition=args.event_definition,
        )
    else:
        if args.to_now:
            # calculate the number of days to run the historic data to now
            today = dt.datetime.now()
            start_date = dt.datetime.strptime(args.start_date, '%Y_%m_%d')
            n_days_to_run = (today - start_date).days
            last_date = today.strftime('%Y_%m_%d')
        else:
            start_date = dt.datetime.strptime(args.start_date, '%Y_%m_%d')
            end_date = dt.datetime.strptime(args.end_date, '%Y_%m_%d')
            n_days_to_run = (end_date - start_date).days + 1
            last_date = args.end_date

        process_pipeline_historic(
            start_date=args.start_date,
            end_date=last_date,
            n_days_since_last_threshold=args.n_days_since_last_threshold,
            max_days_missing_data=args.max_days_missing_data,
            threshold=args.agreement_threshold,
            list_countries=args.list_countries,
            geoserver=args.geoserver,
            geo_client=geo_client,
            depth_band_trigger=args.depth_band_trigger,
            event_definition=args.event_definition,
        )

        for i in range(n_days_to_run-1):
            process_pipeline_historic(
                end_date=last_date,
                n_days_since_last_threshold=args.n_days_since_last_threshold,
                max_days_missing_data=args.max_days_missing_data,
                threshold=args.agreement_threshold,
                list_countries=args.list_countries,
                geoserver=args.geoserver,
                geo_client=geo_client,
                depth_band_trigger=args.depth_band_trigger,
                event_definition=args.event_definition,
            )