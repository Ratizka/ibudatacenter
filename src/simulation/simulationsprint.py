from pathlib import Path

import pandas as pd
import numpy as np

from tqdm import tqdm

simulationrounds = 1000

def loadData():
    stats = pd.read_csv(f"{Path(__file__).parent.parent.parent}/data/ibuwomen.csv")
    
    skitime = pd.read_csv(f"{Path(__file__).parent.parent.parent}/data/advancedskianalysiswomen.csv")
    
    df = pd.merge(stats, skitime, left_on="id", right_on="IBUId", how="inner")
    
    df = df[(df['makuu'].notna()) & (df['pysty'].notna()) & (df['secondsperkmstd'].notna())]
    
    return df


def simulation(data, distance):
    rng = np.random.default_rng(123)
    
    rows = list(data.iterrows())
    results = []
    
    for i, row in rows:
        results.append({"id": row["id"], "name": row["nimi"], "lastname": row["sukunimi"],"positions": []})
            
    for i in tqdm(range(simulationrounds), total = simulationrounds):
        times = []
        
        for i, (_, rivi) in enumerate(rows):
            prone = (rivi['makuu'] + rng.integers(-5, 5)) / 100
            standing = (rivi['pysty'] + rng.integers(-5, 5)) / 100
            
            if prone > 1.00:
                prone = 1
                        
            if standing > 1.00:
                standing = 1
            
            proneOne = rng.binomial(5, prone)
            standingOne = rng.binomial(5, standing)
            shooting = 10 - proneOne - standingOne
            
            skitime = rivi['secondsperkmmean'] + rng.uniform(-rivi['secondsperkmstd']/2, rivi['secondsperkmstd'])
            
            finalSkiTime = skitime * distance
            
            finalTime = finalSkiTime + rng.uniform(20, 25) * shooting
            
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
    
    for i in range(simulationrounds):
        if (playerOne['positions'][i] < playerTwo['positions'][i]):
            one += 1
        else:
            two += 1
    
    print(f"{playerOne['name']}: {one} odds: {round(1/(one/simulationrounds), 3)}")
    
    print(f"{playerTwo['name']}: {two} odds: {round(1/(two/simulationrounds), 3)}")
    

def headtoHeaddf(data):
    
    resultslist = []
    
    for i in data:
        for j in data:
            one = 0
            two = 0
            for k in range(simulationrounds):
                if (i['positions'][k] < j['positions'][k]):
                    one += 1
                else:
                    two += 1
            if one > 0: 
                one = round(1/(one/simulationrounds), 3)
                #print(f"{i['name']}: {one} odds: {one}")
            
            if two > 0:
                two = round(1/(two/simulationrounds), 3)
                #print(f"{j['name']}: {two} odds: {two}")
            
            resultslist.append(
                {
                    "home": i['name'],
                    "away": j['name'],
                    "pari": f"{i['lastname']}-{j['lastname']}",
                    "homeodds": one,
                    "awayodds": two
                }
            )
            
    df = pd.DataFrame(resultslist)
        
    df.to_csv(f"{Path(__file__).parent.parent.parent}/data/h2h.csv", index=False)
         

def winners(data):
    
    resultslist = []
    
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
            winodd = round(1/(wins/simulationrounds), 3)
        if topThree > 0:
            topThreeodds = round(1/(topThree/simulationrounds), 3)
        if topSix > 0:
            topSixodds = round(1/(topSix/simulationrounds), 3)
        if topTen > 0:
            topTenodds = round(1/(topTen/simulationrounds), 3)
        
        resultslist.append(
            {
            "name": i['name'],
            "wins": wins, 
            "win": winodd, 
            "TopThree": topThreeodds,
            "TopSix": topSixodds, 
            "TopTen": topTenodds
            }
        )
        
        #print(f"""{i['name']} \n wins: {wins} odds: {winodd}, TopThree: {topThreeodds}, TopSix: {topSixodds}, TopTen: {topTenodds}""")
        
    df = pd.DataFrame(resultslist)
    
    df.to_csv(f"{Path(__file__).parent.parent.parent}/data/tulokset.csv", index = False)       
        
def main():
    
    data = loadData()
    
    finalresults = simulation(data, 7.5)
    
    #headTohead(finalresults, "BTFIN20812199401", "BTSWE23103199501")
    
    headtoHeaddf(finalresults)
    
    winners(finalresults)
    
if __name__ == "__main__":
    main()