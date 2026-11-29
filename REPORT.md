# Hands-on L11: Report

**Name:** Cailean Matthews
**Student ID:** 801412380
**Email:** cmatth49@charlotte.edu

---

## Seed and commands

Seed used (your student ID): 801412380

The commands you ran, in order. If you deviated from the steps in the README, say where and
why.

```bash
cd ../Assignment4-Streaming-ML && docker compose down
cd ../Handson-L11-Cailean-Matthews
docker compose up -d

docker exec -u root spark-master   pip install numpy
docker exec -u root spark-worker-1 pip install numpy
docker exec -u root spark-worker-2 pip install numpy

docker cp main.py spark-master:/opt/spark/work-dir/
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py task1 /opt/spark/work-dir/shared 801412380

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py task2 /opt/spark/work-dir/shared 801412380

cat shared-folder/output/task1/metrics/*.csv
head -5 shared-folder/output/task2/predictions/*.csv
find shared-folder/models/full -maxdepth 2
docker compose down
```

I changed two things from the README steps. Another Spark cluster from an older assignment
was still running with the same container names, so I stopped it first. I also had to
install numpy in all three containers because the Spark image doesn't have it (see Problems
below).

---

## Results

### Task 1: baseline and full pipeline

Paste the two lines printed by `evaluate()` (also in `shared-folder/output/task1/metrics`),
the five predictions shown and the "saved to" line.

```
seed 801412380: 5761 training rows, 1385 test rows
baseline                         RMSE   390.8   R2  0.071
full                             RMSE   381.7   R2  0.114
full model: 33 assembler inputs, 98 features
+----------------------+---------------+--------+-----+----------+
|neighbourhood_cleansed|room_type      |bedrooms|price|prediction|
+----------------------+---------------+--------+-----+----------+
|Bayview               |Entire home/apt|1.0     |95.0 |98.3      |
|Bernal Heights        |Private room   |1.0     |86.0 |18.5      |
|Bernal Heights        |Entire home/apt|2.0     |220.0|264.1     |
|Bernal Heights        |Private room   |1.0     |130.0|143.8     |
|Castro/Upper Market   |Private room   |1.0     |95.0 |174.8     |
+----------------------+---------------+--------+-----+----------+
only showing top 5 rows
full PipelineModel saved to /opt/spark/work-dir/shared/models/full
```

The metrics CSV:

```
model,rmse,r2
baseline,390.8,0.071
full,381.7,0.114
```

How many training and test rows did your seed give? The slides show 5,780 and 1,366 with
seed 42; why is yours different?

5,761 training and 1,385 test rows. randomSplit assigns each row randomly, so the split is
only about 80/20 and a different seed gives slightly different counts.

### Task 2: scoring with the saved model

Paste the stage list, the RMSE of the loaded model and the five predictions.

```
stages: ['StringIndexerModel', 'OneHotEncoderModel', 'VectorAssembler', 'LinearRegressionModel']
loaded full model                RMSE   381.7   R2  0.114
1385 test rows, 1384 predictions written
+----------------------+---------------+--------+-----+----------+
|neighbourhood_cleansed|room_type      |bedrooms|price|prediction|
+----------------------+---------------+--------+-----+----------+
|Bayview               |Entire home/apt|1.0     |95.0 |98.3      |
|Bernal Heights        |Private room   |1.0     |86.0 |18.5      |
|Bernal Heights        |Entire home/apt|2.0     |220.0|264.1     |
|Bernal Heights        |Private room   |1.0     |130.0|143.8     |
|Castro/Upper Market   |Private room   |1.0     |95.0 |174.8     |
+----------------------+---------------+--------+-----+----------+
only showing top 5 rows
```

The loaded model gives the exact same RMSE (381.7) and the same predictions as the model in
task 1, so saving and loading it worked.

---

## Questions

**1. Baseline versus full.** With seed 42 the lecture gets 221.6 / 0.152 for the baseline
and 220.6 / 0.160 for the full pipeline. What did you get, and how much did 97 more
features buy? The price goes from 10 to 10,000 dollars a night (the `summary()` in the
lecture): how does that affect an RMSE measured in dollars, and why do the numbers change
from seed to seed? Name one change to the pipeline you would try first (slides "Running
Example" with the model table, and "Tuning").

Baseline 390.8 / 0.071, full 381.7 / 0.114. The 97 extra features only cut the RMSE by about
$9. My test set got the $10,000 and $8,000 listings, and since RMSE squares the errors, a few
huge prices dominate it. Which seed puts those outliers in the test set is why the numbers
change so much. I would try predicting log(price) first.

**2. What is in `shared-folder/models/full`?** List its folders (`find shared-folder/models/full
-maxdepth 2`) and say what each holds. Why do we save the PipelineModel rather than the
LinearRegressionModel alone? Which stages of the saved model are fitted models and which
are plain transformers?

```
shared-folder/models/full
shared-folder/models/full/metadata
shared-folder/models/full/stages
shared-folder/models/full/stages/0_StringIndexer_23e34065bf42
shared-folder/models/full/stages/1_OneHotEncoder_971fa3774f2f
shared-folder/models/full/stages/2_VectorAssembler_82420f235b60
shared-folder/models/full/stages/3_LinearRegression_52d49cf9a09f
```

metadata holds the pipeline's class and its list of stages. stages has one folder per stage
with its parameters, plus a data folder for the fitted ones (category labels, coefficients).
We save the whole pipeline so new data gets the same category encoding as in training, not
just the regression. StringIndexer, OneHotEncoder and LinearRegression are fitted models;
VectorAssembler is a plain transformer.

**3. Only transformers at scoring time.** Task 2 ran no `fit()`. Compare the number of
predictions written with the number of test rows: if they differ, where did the rows go,
and which parameter of which stage decides it? What would you have to change in task 2 to
score a stream of listings instead of a Parquet file (slide "Scoring a Stream")?

1,385 test rows but 1,384 predictions. One listing had property_type "Treehouse", which never
appeared in training, so the StringIndexer dropped it because of handleInvalid="skip". The
scoring job took about 17 seconds, mostly Spark startup. For a stream I would use readStream
with the schema and writeStream with a checkpoint, and remove the RMSE and count() calls.

---

## Problems and fixes

Anything that went wrong and what resolved it. Paste the actual error message. If nothing
went wrong, say so.

1. Port / container name conflict. A Spark cluster from an older assignment
(Assignment4-Streaming-ML) was still running with the same container names (spark-master,
etc.) and ports, and it was mounting that project's shared-folder, not this one. I stopped it
with docker compose down in that folder and then ran docker compose up -d here.

2. numpy missing. The first task1 run failed right away when importing pyspark.ml:

```
Traceback (most recent call last):
  File "/opt/spark/work-dir/main.py", line 24, in <module>
    from pyspark.ml import Pipeline, PipelineModel
  File "/opt/spark/python/lib/pyspark.zip/pyspark/ml/__init__.py", line 23, in <module>
  File "/opt/spark/python/lib/pyspark.zip/pyspark/ml/base.py", line 38, in <module>
  File "/opt/spark/python/lib/pyspark.zip/pyspark/ml/param/__init__.py", line 32, in <module>
ModuleNotFoundError: No module named 'numpy'
```

The apache/spark:4.2.0 image doesn't come with numpy, and pyspark.ml needs it. I installed it
in the master and both workers with docker exec -u root (container) pip install numpy, which
got numpy 2.2.6. I didn't change the compose file. Since it's not in the image, this has to be
done again after every docker compose down and up.

3. BLAS warnings (not an error). Task 1 printed "netlib-blas: JNI_OnLoad: dlopen(libblas.so.3)
failed" and the same for lapack. This just means Spark couldn't find the native math library
and used its Java version instead. The job still finished fine, so I left it.
