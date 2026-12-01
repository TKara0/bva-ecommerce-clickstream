"""
Öğrenci 4 - Oturum bazlı satın alma olasılığı modeli (Spark MLlib, 5-fold çapraz doğrulama)

Modeller (hepsi aynı 16 özellik, aynı 5 parça):
  - LogisticRegression : doğrusal, ağırlıklı toplam -> olasılık (baseline, StandardScaler ile)
  - SVM (LinearSVC)    : doğrusal, iki sınıf arasına en geniş boşluğu çizer; olasılık değil mesafe verir
  - RandomForest       : 100 bağımsız ağaç, her biri verinin rastgele bir parçasını görür, oylama (bagging)
  - GBT                : 50 ağaç sırayla, her ağaç öncekilerin hatasını düzeltir (boosting)
  - LR_sizintili       : SADECE gösterim, n_purchases + revenue eklenince AUC ~1.0 olur
  RF ve SVM ayarları ayar_secimi.py ile (CrossValidator, 5-fold) seçildi.

Değerlendirme: 5-fold çapraz doğrulama
  Her ziyarete 0-4 arası rastgele bir parça numarası verilir (seed=42). 5 turda bir parça test,
  kalan 4 parça eğitim olur; her ziyaret tam bir kez testte yer alır.
  - AUC-ROC / AUC-PR : 5 turun ortalaması ve standart sapması
  - Karışıklık matrisi: 5 turun toplamı (= bütün ziyaretler)
  - ROC/PR eğrileri  : 5 turun test tahminleri birleştirilerek (her ziyaretin kendi turundaki puanı)
  Ek kontrol: GBT bir de kullanıcı bazlı 5-fold ile (aynı kullanıcı hem eğitimde hem testte olmasın).

Dengesizlik: satın alan oturum ~%3; weightCol ile sınıf ağırlığı (iki sınıfın toplam ağırlığı eşit).
Accuracy yanıltıcı olduğu için "hep 0 de" tahmininin accuracy'si de yazılıyor.

Çalıştırma (repo kökünden):
  python -m src.ogrenci4.model                     # sadece 100k
  python -m src.ogrenci4.model --sizes 100k 1m 5m  # raporlanan sonuçlar (sonuçlar CSV'ye eklenir)
"""
import argparse
import time

import numpy as np
import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.classification import (GBTClassifier, LinearSVC, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from src.ogrenci1.common import get_spark
from src.ogrenci4.features import FEATURES, LABEL, LEAKY, REPORTS, load_dataset
from src.ogrenci4.plots import make_plots

SEED = 42
K = 5                       # parça (fold) sayısı
LEAK_NAME = "LR_sizintili (gosterim)"


def add_class_weights(train):
    """Pozitif sınıf az olduğu için ağırlığı büyük: her sınıfın toplam ağırlığı yarı yarıya."""
    pos_rate = train.agg(F.avg(LABEL)).first()[0]
    w_pos, w_neg = 0.5 / pos_rate, 0.5 / (1 - pos_rate)
    return train.withColumn("w", F.when(F.col(LABEL) == 1, w_pos).otherwise(w_neg)), pos_rate


def scaled(estimator, cols=FEATURES):
    """LR ve SVM sayıların büyüklüğüne duyarlı -> önce ölçekle."""
    return Pipeline(stages=[
        VectorAssembler(inputCols=cols, outputCol="raw_features"),
        StandardScaler(inputCol="raw_features", outputCol="features", withMean=True),
        estimator])


def plain(estimator):
    """Ağaçlar ölçeğe duyarsız."""
    return Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"), estimator])


def build_models():
    return {
        "LogisticRegression": scaled(LogisticRegression(labelCol=LABEL, weightCol="w", maxIter=100, regParam=0.01)),
        "SVM (LinearSVC)": scaled(LinearSVC(labelCol=LABEL, weightCol="w", maxIter=100, regParam=0.001)),
        "RandomForest": plain(RandomForestClassifier(labelCol=LABEL, weightCol="w", numTrees=100, maxDepth=12,
                                                     featureSubsetStrategy="sqrt", seed=SEED)),
        "GBT": plain(GBTClassifier(labelCol=LABEL, weightCol="w", maxIter=50, maxDepth=5, seed=SEED)),
        LEAK_NAME: scaled(LogisticRegression(labelCol=LABEL, weightCol="w", maxIter=100, regParam=0.01),
                          FEATURES + LEAKY),
    }


def evaluate(pred):
    """AUC'ler Spark evaluator ile; karışıklık matrisi sayıları ayrıca."""
    ev = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="rawPrediction")
    c = pred.agg(
        F.sum(((F.col("prediction") == 1) & (F.col(LABEL) == 1)).cast("int")).alias("tp"),
        F.sum(((F.col("prediction") == 1) & (F.col(LABEL) == 0)).cast("int")).alias("fp"),
        F.sum(((F.col("prediction") == 0) & (F.col(LABEL) == 1)).cast("int")).alias("fn"),
        F.sum(((F.col("prediction") == 0) & (F.col(LABEL) == 0)).cast("int")).alias("tn"),
    ).first()
    return {"auc_roc": ev.setMetricName("areaUnderROC").evaluate(pred),
            "auc_pr": ev.setMetricName("areaUnderPR").evaluate(pred), **c.asDict()}


def rates(tp, fp, fn, tn):
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": precision, "recall": recall, "f1": f1, "accuracy": (tp + tn) / (tp + fp + fn + tn)}


def scores(pred):
    """Pozitif sınıf puanı: olasılık varsa o, yoksa (SVM) ayırıcı çizgiye işaretli mesafe."""
    col = "probability" if "probability" in pred.columns else "rawPrediction"
    return pred.select(vector_to_array(col)[1].alias("p"), LABEL).toPandas()


def curve_points(oof, size, model_name, n_points=200):
    """ROC ve PR eğrisi noktaları, 5 turun test tahminleri birleştirilerek."""
    order = np.argsort(-oof["p"].to_numpy())
    y = oof[LABEL].to_numpy()[order]
    tps, fps = np.cumsum(y), np.cumsum(1 - y)
    idx = np.unique(np.linspace(0, len(y) - 1, n_points).astype(int))
    tpr, fpr = tps[idx] / max(tps[-1], 1), fps[idx] / max(fps[-1], 1)
    return pd.DataFrame({"boyut": size, "model": model_name, "fpr": fpr, "tpr": tpr,
                         "recall": tpr, "precision": tps[idx] / (idx + 1)})


def threshold_table(oof, size, model_name, thresholds=(0.5, 0.6, 0.7, 0.8, 0.85, 0.9, 0.95)):
    """Eşik değişince precision/recall nasıl değişir (precision-recall dengesi)."""
    p, y = oof["p"].to_numpy(), oof[LABEL].to_numpy()
    rows = []
    for t in thresholds:
        pred = p >= t
        tp, fp = int((pred & (y == 1)).sum()), int((pred & (y == 0)).sum())
        fn = int((~pred & (y == 1)).sum())
        rows.append({"boyut": size, "model": model_name, "esik": t, "alir_denen": tp + fp, "tp": tp, "fp": fp,
                     "fn": fn, **{k: round(v, 4) for k, v in rates(tp, fp, fn, int(len(y) - tp - fp - fn)).items()
                                  if k in ("precision", "recall", "f1")}})
    return pd.DataFrame(rows)


def cross_validate(df, fold_col, name, pipe, size):
    """5 tur: parça k test, kalan 4 parça eğitim. Tur sonuçları + birleştirilmiş test tahminleri."""
    folds, oof, imps = [], [], []
    for k in range(K):
        train, _ = add_class_weights(df.filter(F.col(fold_col) != k))
        test = df.filter(F.col(fold_col) == k)
        t1 = time.time()
        model = pipe.fit(train)
        sec = time.time() - t1
        pred = model.transform(test).cache()
        m = evaluate(pred)
        if name != LEAK_NAME:
            oof.append(scores(pred))
        if hasattr(model.stages[-1], "featureImportances"):
            imps.append(model.stages[-1].featureImportances.toArray())
        pred.unpersist()
        folds.append({"boyut": size, "model": name, "fold": k + 1, "n_test": test.count(), **m,
                      "egitim_sn": round(sec, 2)})
        print(f"    {name:<24} tur {k + 1}/{K}  AUC-ROC {m['auc_roc']:.4f}  AUC-PR {m['auc_pr']:.4f}  ({sec:.1f} sn)",
              flush=True)
    return pd.DataFrame(folds), (pd.concat(oof) if oof else None), imps


def summarize(f, size, base):
    """5 turu tek satıra indir: AUC'lerin ortalaması ± sapması, karışıklık matrisinin toplamı."""
    tp, fp, fn, tn = (int(f[c].sum()) for c in ("tp", "fp", "fn", "tn"))
    return {"boyut": size, "model": f["model"].iloc[0], **base,
            "auc_roc": round(f["auc_roc"].mean(), 4), "auc_roc_std": round(f["auc_roc"].std(), 4),
            "auc_pr": round(f["auc_pr"].mean(), 4), "auc_pr_std": round(f["auc_pr"].std(), 4),
            **{k: round(v, 4) for k, v in rates(tp, fp, fn, tn).items()},
            "tp": tp, "fp": fp, "fn": fn, "tn": tn, "egitim_sn": round(f["egitim_sn"].mean(), 2)}


def upsert_csv(new: pd.DataFrame, path, sizes):
    """Aynı boyut tekrar çalıştırılırsa eski satırları silip yenilerini ekle."""
    if path.exists():
        old = pd.read_csv(path)
        new = pd.concat([old[~old["boyut"].isin(sizes)], new], ignore_index=True)
    order = {"100k": 0, "1m": 1, "5m": 2}
    new = new.sort_values("boyut", key=lambda s: s.map(order), kind="stable")
    new.to_csv(path, index=False)
    return new


def run_size(spark, size):
    t0 = time.time()
    df, empty_prefix, source = load_dataset(spark, size)
    df = (df.withColumn("fold", F.floor(F.rand(seed=SEED) * K).cast("int"))                # ziyaret bazlı
            .withColumn("fold_kullanici", F.pmod(F.xxhash64("user_id"), F.lit(K)).cast("int"))  # kullanıcı bazlı
            .cache())
    n = df.count()
    n_empty = empty_prefix.count()
    pos = df.agg(F.avg(LABEL)).first()[0]
    feat_sec = time.time() - t0
    print(f"\n[{size}] {n:,} oturum, kaynak: {source}, tablo hazırlama {feat_sec:.1f} sn "
          f"(öneki boş {n_empty} oturum çıkarıldı), {K}-fold")
    base = {"kaynak": source, "dogrulama": f"{K}-fold", "n_oturum": n, "bos_onek_cikarilan": n_empty,
            "n_train": round(n * (K - 1) / K), "n_test": round(n / K), "pozitif_oran": round(pos, 4),
            "hep0_accuracy": round(1 - pos, 4), "tablo_hazirlama_sn": round(feat_sec, 2)}

    metrics, folds, curves, imps, thr = [], [], [], [], []
    for name, pipe in build_models().items():
        f, oof, imp = cross_validate(df, "fold", name, pipe, size)
        folds.append(f.assign(bolme="ziyaret"))
        metrics.append(summarize(f, size, base))
        if oof is not None:
            curves.append(curve_points(oof, size, name))
            thr.append(threshold_table(oof, size, name))
        if name == "GBT":
            imps.append(pd.DataFrame({"boyut": size, "ozellik": FEATURES,
                                      "onem": np.mean(imp, axis=0).round(4)}).sort_values("onem", ascending=False))
        r = metrics[-1]
        print(f"  {name:<24} AUC-ROC {r['auc_roc']:.3f}±{r['auc_roc_std']:.3f}  AUC-PR {r['auc_pr']:.3f}±"
              f"{r['auc_pr_std']:.3f}  P {r['precision']:.3f}  R {r['recall']:.3f}  F1 {r['f1']:.3f}")

    # Ek kontrol: kullanıcı bazlı 5-fold (test kullanıcıları eğitimde hiç yok)
    f, _, _ = cross_validate(df, "fold_kullanici", "GBT", build_models()["GBT"], size)
    folds.append(f.assign(bolme="kullanici"))
    s = summarize(f, size, base)
    print(f"  GBT (kullanıcı bazlı)      AUC-ROC {s['auc_roc']:.3f}±{s['auc_roc_std']:.3f}  "
          f"AUC-PR {s['auc_pr']:.3f}±{s['auc_pr_std']:.3f}")
    df.unpersist()
    return (pd.DataFrame(metrics), pd.concat(curves), pd.concat(imps), pd.concat(folds), pd.concat(thr))


def main(sizes):
    REPORTS.mkdir(parents=True, exist_ok=True)
    spark = get_spark("BVA-Proje3-Ogrenci4")
    results = [run_size(spark, s) for s in sizes]
    spark.stop()

    metrics = upsert_csv(pd.concat([r[0] for r in results]), REPORTS / "model_metrikleri.csv", sizes)
    upsert_csv(pd.concat([r[1] for r in results]), REPORTS / "egri_noktalari.csv", sizes)
    upsert_csv(pd.concat([r[2] for r in results]), REPORTS / "ozellik_onemi.csv", sizes)
    upsert_csv(pd.concat([r[3] for r in results]), REPORTS / "fold_sonuclari.csv", sizes)
    upsert_csv(pd.concat([r[4] for r in results]), REPORTS / "esik_analizi.csv", sizes)
    make_plots()
    print("\n[ok] reports/ogrenci4/ güncellendi")
    print(metrics[["boyut", "model", "auc_roc", "auc_roc_std", "auc_pr", "auc_pr_std", "precision", "recall",
                   "f1", "accuracy", "hep0_accuracy", "egitim_sn"]].to_string(index=False))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", nargs="+", default=["100k"], choices=["100k", "1m", "5m"])
    main(ap.parse_args().sizes)
