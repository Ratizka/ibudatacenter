import os
import requests
import pandas as pd


def hae_data(url):
    try:
        vastaus = requests.get(url, timeout=240)
        vastaus.raise_for_status()
        return vastaus.json()
    except requests.RequestException as e:
        print(f"Virhe datan haussa: {e}")
        
        
def norm(data):
    return pd.json_normalize(data['Rows'])


def tallenna_csv(data, polku):
    try:
        data.to_csv(f"{os.getcwd()}/data/{polku}.csv", index=False)
        print('CSV-tiedosto luotu onnistuneesti')
    except (FileNotFoundError, PermissionError, ValueError) as e:
        print(f"Virhe CSV:n tallentamisessa: {e}")
        
def main():
    url = 'https://www.biathlonresults.com/modules/sportapi/api/Stats?StatisticId=RUNPERF_M&StatId=RUNPERF&byWhat=ATH&SeasonId=2526&OrganizerId=&GenderId=M&IBUId=&Nat='
    
    data = hae_data(url)
    
    normData = norm(data)
    
    tallenna_csv(normData, 'men')
    
main()