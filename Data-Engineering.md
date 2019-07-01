# Technologie BigData

[TOC]

## Cours 1

### Hadoop

#### Virtual Machine

Mon ip : 192.168.56.101

Reconfigure keyboard : 
``sudo dpkg-reconfigure keyboard-configuration``

Launch hdfs : 
``start-dfs.sh``
jps
``start-yarn.sh``

ou les 2 a la fois :
``start-dfs.sh && start-yarn.sh``

Hadoop interface : 192.168.56.101:50070
Yarn interface : 192.168.56.101:8088

Connect to file system of hdfs :
hdfs dfs -ls /
or
hadoop fs -ls /

Move file :
```terminal
hdfs dfs -put dat_svi_data.csv /user/hadoop/data/
```
Activate Hive :
hive


Hive commands :
```SQL
USE DATASOURCE;
SHOW DATABASES;
SHOW DATABASE test;
SHOW TABLES;

SELECT FROM_UNIXTIME(UNIX_TIMESTAMP());
````


Create data structure scheme:
```SQL
CREATE TABLE svi_data (
    calldate string,
    calltime string,
    callid bigint,
    calltype string,
    calltype2 string,
    phonenumber string,
    userid bigint)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\;';

LOAD DATA INPATH '/user/hadoop/data/dat_svi_data.csv' INTO TABLE svi_data;

SELECT * FROM svi_data LIMIT 10;

SELECT COUNT(*) FROM svi_data;

create external table svi_data_ext (
        call_date string,
        call_time string,
        vdn int,
        offer string,
        call_queue string,
        `user` string,
        call_id int)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\;'
LOCATION '/user/hadoop/data';


CREATE TABLE svi_data_pqt (
    calldate string,
    calltime string,
    callid bigint,
    calltype string,
    calltype2 string,
    phonenumber string,
    userid bigint)
STORED AS PARQUET;

INSERT OVERWRITE TABLE svi_data_pqt SELECT * FROM svi_data;

CREATE TABLE svi_data_orc (
    calldate string,
    calltime string,
    callid bigint,
    calltype string,
    calltype2 string,
    phonenumber string,
    userid bigint)
STORED AS ORC;

INSERT OVERWRITE TABLE svi_data_orc SELECT * FROM svi_data;

```

### SPARK

- BAS: RDD, DATAFrame
- Haut: SQL(HiveQL)

```terminal
spark-sql --master yarn-client
spark-sql --master local[*]
```
interface spark : 192.168.56.101:4040

### Data set
Unpackage tar.gz => tar -zxvf *.tar.gz

### Object data (Json)
- create a folder `json` on hdfs
```terminal
hdfs dfs -mkdir /user/hadoop/json
```
- put all files json on local to cluster hdfs
```terminal
cd public/json
hdfs dfs -put *.json /user/hadoop/json/
```

### Launch Spark version Python: `Pyspark`
Open a terminal and write this
```terminal
$ pyspark
```

```Python
from pyspark import HiveContext 
sc
hctx = HiveContext(sc)
hctx
df = hctx.read.json('/user/hadoop/json')
df.printSchema()
df.write.format('parquet').saveAsTable('datasource.json_google')
```
- instruction of data
![](https://i.imgur.com/o1s6niv.png)

- `LATERAL VIEW EXPLODE(results) MT1` like property `flatten`in `numpy`, generally, it converts all elements in a object(array) to line 
```hive
DESCRIBE json_google;
SELECT status, extracted, result FROM json_google
LATERAL VIEW EXPLODE(results) MT1 as result LIMIT 1;

SELECT status, extracted, result.name FROM json_google
LATERAL VIEW EXPLODE(results) MT1 as result LIMIT 100;

SELECT status, extracted, result.geometry.location FROM json_google
LATERAL VIEW EXPLODE(results) MT1 as result LIMIT 100;

CREATE TABLE googleplace AS SELECT status, extracted, result.name, result.geometry.location FROM json_google LATERAL VIEW EXPLODE(results) MT1 as result;

SELECT ROUND(location.lat,0), ROUND(location.lng,0),
COLLECT_SET(name) as hotels
FROM googleplace
GROUP BY ROUND(location.lat,0), ROUND(location.lng,0);
```
---

## Cours 2


```

### Verify if everything works
```bash
hdfs fsck
```
### Notebook

Nohup permet de lancer un processus 
```bash
nohup jupyter notebook &
```

```bash
htop
```

Let's do some python

```python
# coding : utf-8

from pyspark import SparkContext, HiveContext, SparkConf
import matplotlib.pyplot as plt

conf = SparkConf().setMaster('local[*]')
conf = conf.setAppName('APPTEST')
#conf = conf.set('spark.ui.port','4042')
#This line let define a new port for viewing the UI display of Spark

sc = SparkContext(conf=conf)

hctx = HiveContext(sc)

hctx.sql("SHOW DATABASES").show()
hctx.sql("USE DATASOURCE").show()
hctx.sql("SHOW TABLES").show()

sdata = hctx.sql("SELECT * FROM datasource.svi_data")
sdata.show()

sdata = sdata.repartition(4).persist()
#persist() let store data in RAM

hdata = sdata.rdd.map(lambda x : (x.calltime[:13],1)).groupByKey().mapValues(lambda x : len(list(x))).sortByKey()
hdata.take(5)

%matplotlib inline
plt.ylabel("calls per halfhour");
plt.title("Total Calls");
plt.plot(hdata.values().collect());

udata =sdata.rdd.map(lambda x : (x.calltime[:13],x.phonenumber)).distinct().groupByKey().mapValues(lambda x : len(list(x))).sortByKey()


plt.ylabel("Customers per halfhour");
plt.title("Unique customers");
plt.plot(udata.values().collect());

rdata = hdata.join(udata).mapValues(lambda x : x[0]*1.00/x[1])


plt.ylabel("Customers per halfhour");
plt.title("Call Rate");
plt.plot(rdata.values().collect(), color='r');

plt.hist(rdata.values().collect(), color='r', bins=20);

hdata.keys().take(5)

hdata.join(udata).map(lambda x : (x[0],x[1][0],x[1][1])).take(5)

hdata.values().stats()

udata.values().stats()




sc.stop()

```

### Arrêter la machine correctement

#### Stop scripts

```bash
ps -u hadoop
kill -9 your_notebook_PID
stop-dfs.sh && stop-yarn.sh OR stop-all.sh
sudo poweroff

Pour arrêter tout et stopper correctement les différents services
stop-all.sh

Demander au processus nohup
kill -9 <numero du processus de nohup>

Arrêter la machine
sudo poweroff

```

## Cours 3


Jupyter PID : 1951
Jupyter interface : http://192.168.56.101:9090

```python

from pyspark import SparkContext, SparkConf, HiveContext

#Configuration
# instanciation d'une config Spark
conf = SparkConf()
# paramétrage du nombre de partitions par defaut des RDD
conf = conf.set('spark.sql.shuffle.partitions','4')
# paramétrage du master Spark: local, Yarn (hadoop), Mesos ou Master Spark
conf = conf.setMaster('local[*]')
# Definition du nom de l'app
conf = conf.setAppName('LINREG')
# Def du port 
conf = conf.set('spark.ui.port','5050')

# Démarrage du Context SPARK
sc = SparkContext(conf=conf)

# Démarrage du Context HIVE
hctx =HiveContext(sc)
hctx.sql('USE DATASOURCE')

hctx.sql('SHOW TABLES').show()

# Execution d'une requête et stockage dans un Dataframe
df = hctx.sql('SELECT * FROM svi_data')

# Conversion d'un Dataframe en rdd
rdd = df.rdd
rdd

# Comptage du nombre de ligne du rdd
rdd.count()

# Affichage des N première lignes du rdd
rdd.take(5)

# Mise en cache du dataframe
rdd.persist()
rdd.count()

# Affiche les noms de colonnes du df
for i in df.columns:
    print i
    
# Vérification des formats des données
for i in df.columns:
    print df.rdd.map(lambda x : (len(str(x.asDict()[i])),1)).groupByKey().map(lambda x : (i,x[0],len(list(x[1])))).collect()

```

```python
print "\n--liste des colonnes du DataFrame"

for i in df.columns:
    print i

print "\n--valeur d'une colonne selectionnée par son libellé"
print rdd.map(lambda x: x.asDict()['calldate']).first()

print "\n--Création d'un tupple clé/valeur contenant la longueur de valeur et le chiffre 1"
print rdd.map(lambda x: (len(str(x.asDict()['calldate'])), 1)).take(5)


print "\n-- regroupement par la clé des valeurs"
print rdd.map(lambda x: (len(str(x.asDict()['calldate'])), 1)).groupByKey().first()
print rdd.map(lambda x: (len(str(x.asDict()['calldate'])), 1)).groupByKey().map(lambda x: (x[0], list(x[1]))).first()
print rdd.map(lambda x: (len(str(x.asDict()['calldate'])), 1)).groupByKey().map(lambda x: (x[0], len(list(x[1])))).first()
```

```python
# do some filters (DF MODE)
df.filter('length(calltime)=10').show()
```

```python
# do some filters (RDD mode)
rdd.filter(lambda x : len(x[1])==10).collect()
```

```python
# do some filters (SQL mode)
hctx.sql("SELECT * FROM svi_data WHERE length(calltime)=10").show()
```

```python
#define a function to format date correctly
def datformat(v):
    dp = str(v).split(' ')
    if len(dp)==2:
        tp = dp[1]
    else:
        tp = '00:00:00'
    delt = dp[0].split('/')
    return delt[2]+'-'+delt[1]+'-'+delt[0]+' '+tp
```

```python
rdd.map(lambda x : (datformat(x[1]),x[1])).take(5)
```

```python
datformat('25/03/2007 08:23:56')
```

```python
#import spark types
from pyspark.sql.types import *
#register our functions in SPARKSQL
hctx.registerFunction("DateFormat", lambda x : datformat(x), StringType())
```
```python
hctx.sql("SELECT phonenumber, DateFormat(calltime) as dateStr, \
            UNIX_TIMESTAMP(DateFormat(calltime)) as calltime FROM svi_data").take(3)
```

```python
hctx.sql("SELECT phonenumber,COLLECT_LIST (UNIX_TIMESTAMP(DateFormat(calltime))) as calltime FROM svi_data WHERE phonenumber!='0000000000' GROUP BY phonenumber").take(3)
```

```python

rdd2 = hctx.sql("SELECT phonenumber, COLLECT_LIST(UNIX_TIMESTAMP(DateFormat(calltime))) as call_time FROM svi_data WHERE phonenumber!='0000000000' GROUP BY phonenumber")
rdd2.take(10)
```

```python
rdd2.take(10)
```

```python
import numpy as np
#Define a function to sort and diff an array
def sortDif(seq):
    seq.sort()
    return np.diff(seq)
```

```python
rdd2.filter('SIZE(calltime)>=4').count()
```

```python
rdd3 = rdd2.filter('SIZE(calltime) >= 4')\
.rdd.map(lambda x: (x[0], len(x[1]), sortDif((x[1]))))\
.map(lambda x: (x[0], x[1], trend(x[2])))

rdd3.take(5)
```

```python
rdd4 = hctx.createDataFrame(rdd3.map(lambda x: (x[0], x[1], float(x[2][0]),  float(x[2][1]),  float(x[2][2]),  float(x[2][3]), float(x[2][4]))), ["user", "nbcall", "pente", "const", "pvalue", "rsquared", "stderr"])

rdd4.show()
```

```python
rdd4.filter('pvalue<.05').take(5)
```


```python
rdd4.registerTempTable("user_recall_estimate")

#Load data in hive
MyCreateQuery="CREATE TABLE datasource.usr_recall_est AS SELECT * FROM user_recall_estimate"
#hctx.sql("DROP TABLE datasource.usr_recall_est ")
hctx.sql(MyCreateQuery)
```

```python
sc.stop()
```

## Cours 4

```python
# coding : utf-8
from pyspark import SparkContext, SparkConf, HiveContext

# Quelques Param de Conf
conf = SparkConf()
conf = conf.set('spark.sql.shuffle.partitions', '4')
conf = conf.setMaster('local[*]')
conf = conf.setAppName('SPARK DATAFRAME')
conf = conf.set('spark.ui.port', '5050')

# Demarrage du Context SPARK
sc = SparkContext(conf=conf )

# Create HiveContext
hctx = HiveContext(sc)

# Selection de la base de donnée HIVE à utiliser
hctx.sql("USE DATASOURCE")

hctx.sql("SHOW TABLES").show()

#df = hctx.read.csv(path='file:///home/hadoop/public/dat_iad_stb_model.tsv', header=False, sep='\t', inferSchema=True)
df = hctx.read.csv(path='file:///home/hadoop/public/dat_iad_stb_model.tsv', header=False, sep='\t', inferSchema=True, nullValue='?')

df.count()

df.printSchema()

df = df.toDF('dat_phto','idnt_comp_serv','rnd_samp','anc_actv','ref_date','dat_rsil_cds','flg_rsil',
             'val_debit_down','libl_res','libl_tech','nb_iad','iad_anc_info','iad_userkey2',
             'fdate_iad_anc','iad_model','iad_vendor','iad_softwarever','rk_asc_iad_conf',
             'nb_stb','stb_anc_info','fdate_stb_anc','stb_model','stb_vendor','stb_softwarever',
             'rk_asc_stb_conf','noiadinfo','nostbinfo')
             
             
df.printSchema()

df.write.format('orc').mode('overwrite').saveAsTable('iad_stb_model')

hctx.sql("SHOW TABLES").show()

#Recuperation de données
query = "SELECT * FROM iad_stb_model"

#Execution de la requête
dtf = hctx.sql(query)
dtf.show()

# dtf est un dataframe
dtf

dtf.printSchema()

dtf.show(10)

# Supprimer des colonnes
dtf = dtf.drop(dtf.dat_phto)
dtf = dtf.drop(dtf.ref_date)

# Modifier des colonnes
from pyspark.sql import functions as F
dtf = dtf.withColumn("flg_rsil", F.when(dtf.dat_rsil_cds=='?',0).otherwise(1))

dtf.show()

# Filtrer des colonnes / Sélectionner des colonnes
dtf2 = dtf.select(dtf.idnt_comp_serv, dtf.flg_rsil, dtf.rnd_samp).where("rnd_samp=1")

dtf.selectExpr('idnt_comp_serv AS chpA', 'flg_rsil').where("rnd_samp=1 AND flg_rsil=0").show()


# Faire des JOIN
dtf.join(dtf2, ((dtf.idnt_comp_serv == dtf2.idnt_comp_serv) & (dtf.rnd_samp == dtf2.rnd_samp))).show()


# Calculer des aggrégats
df.groupBy('flg_rsil').count().show() 


#Calcule de covariance entre 2 colonnes
dtf.selectExpr('flg_rsil', 'CAST(val_debit_down AS INT) as val_debit_down').\
where(dtf.rnd_samp == 1).cov("flg_rsil", "val_debit_down")

#Tableau croisé à deux entrée
dtf.crosstab("flg_rsil", "libl_res").show()

# FreqItem : items that appear more than X % of column
dtf.stat.freqItems(["rnd_samp", "anc_actv", "dat_rsil_cds"], 0.10).collect()

# Suppression de doublons (global distinct)
dtf.dropDuplicates().count()

#Suppression de doublons sur des colonnes définies
dtf.dropDuplicates(['flg_rsil', 'rnd_samp'])

```

```python
from pyspark import SparkContext, HiveContext, SparkConf

conf = SparkConf()
conf = conf.set('spark.sql.shuffle.partitions', '4')
conf = conf.setMaster('local[*]')
conf = conf.setAppName('MASERATI_RNF')

sc = SparkContext(conf=conf)

hctx = HiveContext(sc)

# Python UDF with DataFrame
import re

def removeCar(str):
    return re.sub("[a-zA-Z]", "", str, 0)

def removeDig(str):
    return re.sub("\d", "", str, 0)

def removeSpe(str):
    return re.sub("\W", "", str, 0)
    

# Define an UDF (data types)
from pyspark.sql.types import *

schema = StringType()

from pyspark.sql.functions import udf

UDFremoveDig = udf(removeDig, schema)
UDFremoveCar = udf(removeCar, schema)
UDFremoveSpe = udf(removeSpe, schema)
```

```python
# Transfert des données dans un RDD
rdd = hctx.sql("SELECT DISTINCT IDNT_COMP_SERV, ANC_ACTV,FLG_RSIL, \
                VAL_DEBIT_DOWN, LIBL_RES, LIBL_TECH, NB_IAD, \
                IAD_ANC_INFO, IAD_USERKEY2, FDATE_IAD_ANC, \
                IAD_MODEL, IAD_VENDOR, IAD_SOFTWAREVER, \
                RK_ASC_IAD_CONF, NB_STB, STB_ANC_INFO, \
                FDATE_STB_ANC, STB_MODEL, STB_VENDOR, STB_SOFTWAREVER, \
                RK_ASC_STB_CONF, NOIADINFO, NOSTBINFO FROM \
                 datasource.iad_stb_model A WHERE RND_SAMP=1")
    

# Contrôle du nombre de partitions
rdd.rdd.getNumPartitions()

©

# Contrôle et gestion des doublons
NonUnique = rdd.rdd.map(lambda x: (int(x.IDNT_COMP_SERV),1)).reduceByKey(lambda x,y: x+y).filter(lambda x: x[1]>1).keys().collect()

print(NonUnique)

print NonUnique

rdd = rdd.filter('IDNT_COMP_SERV NOT IN '+str(NonUnique).replace('[','(').replace(']',')'))

rdd.persist()
rdd.count() 



# Récupération des champs utiles et variables quantitatives
train = rdd.map(lambda x: (x.IDNT_COMP_SERV, (x.IDNT_COMP_SERV, x.FLG_RSIL, x.ANC_ACTV, x.VAL_DEBIT_DOWN, x.IAD_ANC_INFO, x.NB_IAD, x.FDATE_IAD_ANC, x.RK_ASC_IAD_CONF, x.STB_ANC_INFO, x.NB_STB_ANC, x.FDATE_STB_ANC, x.RK_ASC_STB_CONF, x.NO)))
```
---

Découpage supervisé par arbre

## Cours 5

Suite du script `PYSPARK_DATAFRAME`

```python

dtf.withColumn("noDigit", UDFremoveDig("iad_softwarever"))\
    .withColumn("noCar", UDFremoveCar("iad_softwarever"))\
    .withColumn("noSpe", UDFremoveSpe("iad_softwarever"))\
    .select("iad_softwarever", "noDigit", "noCar", "noSpe").show(truncate=False)
```


On reprend `PYSPARK_RNF`
```python
# coding: UTF-8
from pyspark import SparkContext, SparkConf, HiveContext

#Queslques paramètres de conf
conf = SparkConf()
conf = conf.set('spark.sql.shuffle.partitions', '4')
conf = conf.setMaster('local[*]')
conf = conf.setAppName('MASERATI_RNF')
conf = conf.set('spark.ui.port', '5050')

# Démarrage du context SPARK
sc = SparkContext(conf=conf)

#Create Hive Context
hctx = HiveContext(sc)

#Selection de la BDD Hive à utiliser
hctx.sql("USE DATASOURCE")

# Transfert des données dans un RDD
rdd = hctx.sql("\
    SELECT DISTINCT \
        IDNT_COMP_SERV, ANC_ACTV, FLG_RSIL, \
        VAL_DEBIT_DOWN, LIBL_RES, LIBL_TECH, NB_IAD, \
        IAD_ANC_INFO, IAD_USERKEY2, FDATE_IAD_ANC, \
        IAD_MODEL, IAD_VENDOR, IAD_SOFTWAREVER, \
        RK_ASC_IAD_CONF, RK_ASC_STB_CONF, NB_STB, STB_ANC_INFO, \
        FDATE_STB_ANC, NOIADINFO, NOSTBINFO \
    FROM datasource.iad_stb_model A WHERE rnd_samp=1")


# Transfert des données dans un RDD (BONNE VERSION)
rdd = hctx.sql("\
    SELECT DISTINCT \
        IDNT_COMP_SERV, ANC_ACTV, FLG_RSIL, \
        VAL_DEBIT_DOWN, LIBL_RES, LIBL_TECH, NB_IAD, \
        IAD_ANC_INFO, IAD_USERKEY2, FDATE_IAD_ANC, \
        IAD_MODEL, IAD_VENDOR, IAD_SOFTWAREVER, \
        RK_ASC_IAD_CONF, NB_STB, STB_ANC_INFO, \
        FDATE_STB_ANC, STB_MODEL, STB_VENDOR, STB_SOFTWAREVER, \
        RK_ASC_STB_CONF, NOIADINFO, NOSTBINFO \
    FROM datasource.iad_stb_model A WHERE rnd_samp=1")



rdd.count()

# controle et gestion des doublons
NonUnique = rdd.rdd.map(lambda x: (int(x.IDNT_COMP_SERV),1)).reduceByKey(lambda x,y: x+y).filter(lambda x: x[1]>1).keys().collect()


print(NonUnique)


len(NonUnique)


'idnt_comp_serv NOT IN ' + str(NonUnique).replace('[', '(').replace(']', ')')


rdd = rdd.filter('idnt_comp_serv NOT IN ' + str(NonUnique).replace('[', '(').replace(']', ')'))


# Controle du nombre de partitions
rdd.rdd.getNumPartitions()


rdd.persist()
rdd.count()


rdd.dtypes


# Création de fonction permettant de gérer les valeurs regroupées par un K, V join
def JoinListAppender(aList, aValue):
    aList.append(aValue)
    return tuple(aList)



# Récupération des champs utiles et variables quantitatives
train = rdd.rdd.map(lambda x: (x.IDNT_COMP_SERV, (x.IDNT_COMP_SERV, x.FLG_RSIL, x.ANC_ACTV, x.VAL_DEBIT_DOWN, \
                                             x.IAD_ANC_INFO, x.NB_IAD, x.FDATE_IAD_ANC,x.RK_ASC_IAD_CONF, \
                                             x.STB_ANC_INFO,x.NB_STB, x.FDATE_STB_ANC, x.RK_ASC_STB_CONF, \
                                             x.NOIADINFO, x.NOSTBINFO)))
                                             
train.map(lambda x : x[1]).take(5)    


# RECUPERATION DU NOMBRE TOTAL DE VARIABLE
NQuantvar = train.map(lambda x : len(x[1])).first()
print NQuantvar-2


#GESTION DES VALEURS MANQUANTES POUR LES VARIABLES QUANTITATIVES
def MissingRecode(arr):
    return [-1 if v is None else v for v in arr]
    

# Test de la fonction
MissingRecode((610004151979, 0, 5, 20000.0, None, None, None, None, 2, 2, 2, 1, 0))

# Application de la fonction de recodage
train = train.map(lambda x: (x[0], MissingRecode(x[1])))

train.take(10)


train.persist()
train.count()


# Encodage des variables catégorielles en entier
for i in rdd.dtypes:
    if i[1] == "string":
            j = int(rdd.columns.index(i[0]))
            valList = rdd.rdd.map(lambda x: (x[j], 1)).groupByKey().map(lambda x: x[0]).collect()

            print valList
            
            recode = rdd.rdd.map(lambda x: (x.IDNT_COMP_SERV, valList.index(x[j])))
            train = train.join(recode).map(lambda x: (x[0], JoinListAppender(list((x[1][0])), x[1][1])))
            

train.first()


train.unpersist()
rain = train.partitionBy(4).persist()
train.count()


# Control du nombre de partitions
train.getNumPartitions()


train.map(lambda x: x[1]).first()

# Creation du labeledPoint à partir du RDD
from pyspark.mllib.linalg import SparseVector, DenseVector
from pyspark.mllib.linalg import Vector
from pyspark.mllib.regression import LabeledPoint

# Recuperation du nombre total de variable
Nvar = train.map(lambda x: len(x[1])).first()
print Nvar

lp = train.map(lambda x : (x[0], LabeledPoint(float(x[1][1]),\
                          DenseVector([x[1][i] for i in range(2,Nvar)]))))
lp.take(5)



# Création de variables categorielles et du nombre de modalités format Python dict (pour indicter à Random Tree quelles sont les var catégorielles)

catFeatInfo = {}

for i in range(NQuantvar-1, Nvar-2):
    catBins = lp.map(lambda x: x[1].features[i]).distinct().count()
    catFeatInfo.update(dict({i: catBins}))

print catFeatInfo


#creat a train and test sample
(lpTrain,lpTest) = lp.randomSplit([0.7,0.3])

print ("N apprentisage %d N - Test %d" %(lpTrain.count(),lpTest.count()))

#librairie pour la foret aléatoire
from pyspark.mllib.tree import RandomForest

# Train Model
lpTrain.persist()
RNFModel = RandomForest.trainRegressor(lpTrain.map(lambda x : x[1]), categoricalFeaturesInfo=catFeatInfo,
                                        numTrees=10, featureSubsetStrategy="sqrt",
                                          impurity='variance', maxDepth=4, maxBins=96, seed=12345)
                                          
RNFModel


# Sauvegarde du model sur le HDFS
RNFModel.save(sc, "/user/hadoop/MODELS/RNFMODEL_01")
# Chargement du model
from pyspark.mllib.tree import *
Model = RandomForestModel.load(sc, "/user/hadoop/MODELS/RNFMODEL_01")
print Model


lpTrain.map(lambda x : x[1].label).stats()


# Apply model to test
Preds = RNFModel.predict(lpTrain.map(lambda x : x[1].features))
Preds.stats()


Preds.take(10)

# Zip les predictions aux ids clients
kPreds=lpTest.map(lambda x : (x[0], x[1].label)).zip(Preds).zip(Preds).map(lambda x : (x[0][0],x[0][1], x[1]))


lpTest.map(lambda x : (x[0], x[1].label)).zip(Preds).take(1)


kPreds.first()


kPreds.map(lambda x : (x[1], x[2])).reduceByKey(lambda x,y : np.mean(x)).collect()



#Calcul de la courbe de lift
Nrows = kPreds.count()
Tres = kPreds.map(lambda x : x[1]).reduce(lambda x,y :x+y)
print(Nrows, Tres)

res =kPreds.map(lambda x: (x[2, x[1]]).sortByKey(ascending=False).zipWithindex()\
               .map(lambda x : (x[1]*100/Nrows,(1, x[0][1]))).reduceByKey(lambda x,y : (x[0]+ y[0], x[1]+y[1]))\
               .map(lambda x : (x[0], x[1][0], x[1][1], x[1][1]*1.00/Tres)))



res = kPreds.map(lambda x: (x[2], x[1]))\
    .sortByKey(ascending=False).zipWithIndex()\
    .map(lambda x: (x[1] * 100/Nrows, (1, x[0][1]))).reduceByKey(lambda x,y: (x[0] + y[0], x[1] + y[1]))\
    .map(lambda x: (x[0], x[1][0], x[1][1] * 1.00/Tres))

res.take(5)


# prends ça nardine : Merci Sardine ! Ça marche pô : moi si :'(
# ça retourne un truc du style : (0, 206, 12395.0, 0.025409639468068314), mais la 3e valeur est bcp trop grande

res =kPreds.map(lambda x: (x[2], x[1])).sortByKey(ascending=False).zipWithIndex()\
               .map(lambda x : (x[1]*100/Nrows,(1, x[0][1]))).reduceByKey(lambda x,y : (x[0]+ y[0], x[1]+y[1]))\
               .map(lambda x : (x[0], x[1][0], x[1][1], x[1][1]*1.00/Tres))


et ça :+1: 

#niveau de lift a x%
cutOff = 10
Lift = res.filter(lambda x :x[0]<cutOff).map(lambda x: x[3]).sum()/(cutOff/100.00)
print Lift


# Optimisation des paramètres du modele

elapsed = time.time() - start_time
print ("numTrees : %d - Depth : %d Lift : %f - (%f s.) % (i, j, Lift, elapsed)")



## Ça sort du four les frérots !

#OPTIMISATION DES PARAMETRE DU MODELE
import time

#lpTrain.persist()
cutOff = 10

for i in (10,20,50):
    for j in (6, 8, 10, 16):
        start_time = time.time()
        print("Make America Great Again !")
        RNFModel = RandomForest.trainRegressor(lpTrain.map(lambda x: x[1]),
                                               categoricalFeaturesInfo= catFeatInfo,
                                               numTrees=i,
                                               featureSubsetStrategy="sqrt",
                                               impurity='variance',
                                               maxDepth=j,
                                               maxBins=94,
                                               seed=12345)
        Preds = RNFModel.predict(lpTest.map(lambda x: x[1].features))
        kPreds = lpTest.map(lambda x: (x[0], x[1].label)).zip(Preds).map(lambda x : (x[0][0], x[0][1], x[1]))
        res = kPreds.map(lambda x: (x[2], x[1])).sortByKey(ascending=False).zipWithIndex()\
               .map(lambda x : (x[1]*100/Nrows,(1, x[0][1]))).reduceByKey(lambda x,y : (x[0]+ y[0], x[1]+y[1]))\
               .map(lambda x : (x[0], x[1][0], x[1][1], x[1][1]*1.00/Tres))
        Lift = res.filter(lambda x :x[0] < cutOff).map(lambda x: x[3]).sum()/(cutOff/100.00)
        elapsed = time.time() - start_time
        print ("numTrees: %d - Depth : %d - Lift : %f - (%f s.)" %(i,j,Lift,elapsed))


```

```python
# coding : utf-8

from pyspark import SparkContext, SparkConf, HiveContext

#Quelques Param de Conf
conf = SparkConf()
conf = conf.set('spark.sql.shuffle.partitions', '4')
conf = conf.setMaster('local[*]')
conf = conf.setAppName('K-MEANS')
conf = conf.set('spark.ui.port', '5050')

# Demarrage du Context SPARK
sc = SparkContext(conf=conf )
#Create HiveContext
hctx = HiveContext(sc)

fpath ='file:///home/hadoop/public/dat_dts_mod_rcu.csv'

df = hctx.read.csv(path=fpath, sep=',', header=True, inferSchema=True)

df.printSchema()

df = df.filter('`dts_mod_rcu.nb_tickets_cli` > 0')\
    .selectExpr('`dts_mod_rcu.code_client_rcu` as code_client_rcu',\
               '`dts_mod_rcu.age_fin` as age_fin',\
               '`dts_mod_rcu.nb_personnes_foyer_fin` as nb_personnes_foyer_fin',\
               '`dts_mod_rcu.ca_cli` as ca_cli',\
               '`dts_mod_rcu.nb_tickets_bio_cli` as nb_tickets_bio_cli',\
               '`dts_mod_rcu.nb_tickets_epicerie_cli` as nb_tickets_epicerie_cli')

df = df.persist()
df.count()

df.printSchema()

varList=[]

for c in df.dtypes:
    if (c[1]=="string" and c[0]<>'code_client_rcu' or 'part' in c[0]):
        print 'droping (0)'.format(c)
        df=df.drop(c[0])
    elif c[0] <>'code_client_rcu':
        varList.append(c[0])
        
for c in df.columns :
    df.select(c).describe().show()
    
# Deal with missing values : set 0.0 for missing features

df=df.na.fill(0.0)

# Create Features from DF

from pyspark.mllib.linalg import Vectors
from pyspark.mllib.clustering import KMeans, KMeansModel
from pyspark.mllib.feature import StandardScaler, StandardScalerModel

data = df.rdd.map(lambda x :(x[0], Vectors.dense(x[1:])))

key = df.rdd.map(lambda x: (x[0]))
features = df.rdd.map(lambda x : (x[1:]))

key.take(5)

features.take(5)

# Standardize features : using each feature mean and std deviation
scaler = StandardScaler(withStd=True, withMean=True).fit(features)
stdfeat = scaler.transform(features) 

stdfeat.take(5)

#Zip complete RDD
data = key.zip(stdfeat)
data = data.repartition(4)

data = data.persist()
data.count()

data.take(1)

from math import sqrt

def error(clusters, point):
    center = clusters.centers[clusters.predict(point)]
    return sqrt(sum([x**2 for x in (point-center)]))
    
    
outPut = []
xk = []

for k in range(2, 10):
    clusters = KMeans.train(data.map(lambda x: (x[1])),\
                           k,\
                           maxIterations=100,\
                           initializationMode="k-means||",\
                           seed=12345,\
                           initializationSteps=5,\
                           epsilon=1e-4)

    WSSSE = (data.map(lambda x: (x[1]))\
            .map(lambda x: error(clusters, x))\
            .reduce(lambda x, y: x + y))

    outPut.append(WSSSE)
    xk.append(k)
    
    print("\t- WSSSE for K({0})-means = {1}".format(k, WSSSE))
    

import matplotlib.pyplot as plt
%matplotlib inline
plt.plot(xk,outPut)
plt.show()

clusters = KMeans.train(data.map(lambda x: (x[1])),\
                       5,\
                       maxIterations=100,\
                       initializationMode="random",\
                       seed=12345,\
                       initializationSteps=5,\
                       epsilon=1e-3)

print clusters.clusterCenters

output = data.map(lambda x: x[0]).zip(clusters.predict(data.map(lambda y: (y[1]))))\
.toDF(["code_client_rcu", "cluster"])

final = df.join(output, ["code_client_rcu"])
final.groupBy("cluster").count().show()

for i in range(0, len(clusters.clusterCenters)):
    print("\n--cluster {0} description".format(i))
    print(final.filter("cluster={0}".format(i)).describe(varList).show())
    


```
- maxDepth est un indicateur de sur-apprentissage
- Comment déterminer la valeur de numTrees ? 
    - Suivant featureSubsetStrategy="sqrt" (la valeur "sqrt" étant considéré comme une des meilleures options)
    - --> choisir au moins la racine carrée du nombre minimum d'élements dans le dataset