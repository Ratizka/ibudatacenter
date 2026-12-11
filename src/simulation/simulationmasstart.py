import math
from pathlib import Path

import pandas as pd
import numpy as np

from tqdm import tqdm

def loadData():
    stats = pd.read_csv(f"{Path(__file__).parent.parent.parent}/data/ibuwomen.csv")
    
    skitime = pd.read_csv(f"{Path(__file__).parent.parent.parent}/data/hiihtoajatnaisetanalyysifiltered.csv")
    
    df = pd.merge(stats, skitime, left_on="id", right_on="IBUId", how="inner")
    
    df = df[(df['makuu'].notna()) & (df['pysty'].notna()) & (df['secondsperkmstd'].notna())]
    
    return df


def simulation(data):  
    rng = np.random.default_rng(123)
    
    rows = list(data.iterrows())
    results = []
    
    for i, row in rows:
        results.append({"id": row["id"], "name": row["nimi"], "positions": []})
            
    for i in tqdm(range(1000), total=1000):
        times = []
        
        for i, (_, rivi) in enumerate(rows):
            prone = (rivi['makuu'] + rng.integers(-5, 2)) / 100
            standing = (rivi['pysty'] + rng.integers(-5, 2)) / 100
            
            proneOne = rng.binomial(5, prone)
            proneTwo = rng.binomial(5, prone)
            standingOne = rng.binomial(5, standing)
            standingTwo = rng.binomial(5, standing)
            
            shooting = 20 - proneOne - proneTwo - standingOne - standingTwo
                
            skitime = rivi['secondsperkmmean'] + rng.uniform(-rivi['secondsperkmstd'], rivi['secondsperkmstd'])
            
            finalSkiTime = skitime * 15
            
            finalTime = finalSkiTime + 25 * shooting
            
            times.append((finalTime, i, rivi['IBUId']))
            
        times.sort(key=lambda item: item[0])

        position = 0

        for rankIndex, (finalTime, resultIndex, id) in enumerate(times):
            position = position + 1

            results[resultIndex]["positions"].append(position)
            
        #print(times)
        
        #print(results)

    return results
            

def headTohead(data, athleteOne, athleteTwo):
    
    playerOne = None
    playerTwo = None
    
    for i in data:
        if i['id'] == athleteOne:
            playerOne = i
        
        if i['id'] == athleteTwo:
            playerTwo = i
            
    one = 0
    two = 0
    
    print(playerOne)
    print(playerTwo)
    
    for i in range(1000):
        if (playerOne['positions'][i] < playerTwo['positions'][i]):
            one += 1
        else:
            two += 1
    
    print(f"{playerOne['name']}: {one} odds: {round(1/(one/1000), 3)}")
    
    print(f"{playerTwo['name']}: {two} odds: {round(1/(two/1000), 3)}")
    

def winners(data):
    for i in data:
        wins = 0
        topThree = 0
        topSix = 0
        topTen = 0
        
        for j in i['positions']:
            if j == 1:
                wins += 1
            
            if j < 4:
                topThree += 1
        
            if j < 7:
                topSix += 1
            
            if j < 10:
                topTen += 1
            
        winodd = 0
        topThreeodds = 0
        topSixodds = 0
        topTenodds = 0
        
        if wins > 0:
            winodd = round(1/(wins/1000), 3)
        if topThree > 0:
            topThreeodds = round(1/(topThree/1000), 3)
        if topSix > 0:
            topSixodds = round(1/(topSix/1000), 3)
        if topTen > 0:
            topTenodds = round(1/(topTen/1000), 3)                           
        
        print(f"""{i['name']} \n wins: {wins} odds: {winodd}, TopThree: {topThreeodds}, TopSix: {topSixodds}, TopTen: {topTenodds}""")
                
        
def main():
    
    data = loadData()
    
    finalresults = simulation(data)
    
    headTohead(finalresults, "BTFIN20812199401", "BTSWE23103199501")
    
    winners(finalresults)
    
if __name__ == "__main__":
    main()