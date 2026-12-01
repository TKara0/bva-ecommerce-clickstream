"""
Öğrenci 4 - Random Forest ve SVM ayar seçimi (Spark MLlib CrossValidator, 5-fold)

Her ayar 5 kez eğitilir (model.py ile AYNI 5 parça, foldCol="fold"), ortalama AUC-PR'ı en yüksek
olan ayar seçilir. Seçilen ayarlar model.py'deki build_models() içine yazıldı:
  RandomForest: numTrees=100, maxDepth=12      SVM (LinearSVC): regParam=0.001

Not: Ayar seçimi ile değerlendirme aynı parçaları kullanıyor; ayarlar arasındaki fark küçük
olduğu için bunun sonuca etkisi ihmal edilebilir düzeyde (bkz. reports/ogrenci4/ayar_secimi.csv).

Çalıştırma (repo kökünden):  python -m src.ogrenci4.ayar_secimi --size 5m
"""
import argparse
import time

import pandas as pd
from pyspark.ml.classification import LinearSVC, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

from src.ogrenci1.common import get_spark
from src.ogrenci4.features import LABEL, REPORTS, load_dataset
from src.ogrenci4.model import K, SEED, add_class_weights, plain, scaled


def run(size):
    spark = get_spark("BVA-Proje3-Ogrenci4-ayar")
    df, _, _ = load_dataset(spark, size)
    df, _ = add_class_weights(df.withColumn("fold", F.floor(F.rand(seed=SEED) * K).cast("int")))
    df = df.cache()
    print(f"[{size}] {df.count():,} oturum, {K}-fold")

    rf = RandomForestClassifier(labelCol=LABEL, weightCol="w", numTrees=100, featureSubsetStrategy="sqrt", seed=SEED)
    svm = LinearSVC(labelCol=LABEL, weightCol="w", maxIter=100)
    denemeler = {
        "RandomForest": (plain(rf), ParamGridBuilder().addGrid(rf.maxDepth, [8, 12]).build()),
        "SVM (LinearSVC)": (scaled(svm), ParamGridBuilder().addGrid(svm.regParam, [0.001, 0.01, 0.1]).build()),
    }
    ev = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR")
    rows = []
    for name, (pipe, grid) in denemeler.items():
        t0 = time.time()
        cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid, evaluator=ev, numFolds=K, foldCol="fold", seed=SEED).fit(df)
        best = max(range(len(grid)), key=lambda i: cv.avgMetrics[i])
        for i, (g, avg, std) in enumerate(zip(grid, cv.avgMetrics, cv.stdMetrics)):
            ayar = ", ".join(f"{p.name}={v}" for p, v in g.items())
            rows.append({"boyut": size, "model": name, "ayar": ayar, "auc_pr_ort": round(avg, 4),
                         "auc_pr_std": round(std, 4), "secildi": i == best})
            print(f"  {name:<16} {ayar:<16} {K}-fold AUC-PR {avg:.4f} ± {std:.4f}{'  <- seçildi' if i == best else ''}")
        print(f"  ({time.time() - t0:.0f} sn)")
    spark.stop()
    pd.DataFrame(rows).to_csv(REPORTS / "ayar_secimi.csv", index=False)
    print("[ok] reports/ogrenci4/ayar_secimi.csv")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", default="100k", choices=["100k", "1m", "5m"])
    run(ap.parse_args().size)
