"""
Öğrenci 4 - Grafikler (model.py sonunda otomatik çağrılır, tek başına da çalışır)

  ozellik_onemi.png     GBT özellik önemi (en büyük boyut, 5 turun ortalaması)
  roc_pr_egrisi.png     ROC ve precision-recall eğrileri (en büyük boyut, 4 model, 5 turun test tahminleri)
  egitim_suresi.png     boyuta göre eğitim süresi ve AUC (5-fold ortalaması)

python -m src.ogrenci4.plots
"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.ogrenci4.features import REPORTS

ORDER = ["100k", "1m", "5m"]
MODELS = ["LogisticRegression", "SVM (LinearSVC)", "RandomForest", "GBT"]
STYLE = {"LogisticRegression": ("--", "#8c8c8c"), "SVM (LinearSVC)": ("-.", "#b07aa1"),
         "RandomForest": (":", "#59a14f"), "GBT": ("-", "#3b6ea5")}


def make_plots():
    met = pd.read_csv(REPORTS / "model_metrikleri.csv")
    cur = pd.read_csv(REPORTS / "egri_noktalari.csv")
    imp = pd.read_csv(REPORTS / "ozellik_onemi.csv")
    sizes = [s for s in ORDER if s in set(met["boyut"])]
    big = sizes[-1]
    models = [m for m in MODELS if m in set(met["model"])]

    # 1) Özellik önemi (en büyük boyut)
    d = imp[imp["boyut"] == big].sort_values("onem")
    fig, ax = plt.subplots(figsize=(7, 5.5))
    ax.barh(d["ozellik"], d["onem"], color="#3b6ea5")
    ax.set_xlabel("Önem (GBT featureImportances, 5 turun ortalaması)")
    ax.set_title(f"Satın almayı belirleyen davranışlar – GBT, {big}")
    fig.tight_layout(); fig.savefig(REPORTS / "ozellik_onemi.png", dpi=130); plt.close(fig)

    # 2) ROC + PR eğrileri (en büyük boyut, 4 model)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.6))
    for m in models:
        c = cur[(cur["boyut"] == big) & (cur["model"] == m)]
        r = met[(met["boyut"] == big) & (met["model"] == m)]
        if c.empty or r.empty:
            continue
        r = r.iloc[0]
        ls, col = STYLE[m]
        a1.plot(c["fpr"], c["tpr"], ls, color=col, label=f"{m} (AUC {r['auc_roc']:.3f})")
        a2.plot(c["recall"], c["precision"], ls, color=col, label=f"{m} (AP {r['auc_pr']:.3f})")
    a1.plot([0, 1], [0, 1], ":", color="lightgray", label="rastgele")
    pos = met[met["boyut"] == big]["pozitif_oran"].iloc[0]
    a2.axhline(pos, ls=":", color="lightgray", label=f"rastgele (~{pos:.3f})")
    a1.set(xlabel="Yanlış pozitif oranı", ylabel="Doğru pozitif oranı (recall)", title=f"ROC eğrisi ({big}, 5-fold)")
    a2.set(xlabel="Recall", ylabel="Precision", title=f"Precision-Recall eğrisi ({big}, 5-fold)")
    a1.legend(fontsize=7); a2.legend(fontsize=7)
    fig.tight_layout(); fig.savefig(REPORTS / "roc_pr_egrisi.png", dpi=130); plt.close(fig)

    # 3) Boyuta göre eğitim süresi + AUC
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4))
    for m in models:
        d = met[met["model"] == m].set_index("boyut").reindex(sizes)
        ls, col = STYLE[m]
        a1.plot(sizes, d["egitim_sn"], "o" + ls, color=col, label=m)
        a2.plot(sizes, d["auc_roc"], "o" + ls, color=col, label=f"{m} AUC-ROC")
        a2.plot(sizes, d["auc_pr"], "s" + ls, color=col, alpha=0.6, label=f"{m} AUC-PR")
    a1.set(xlabel="Veri boyutu (olay)", ylabel="Eğitim süresi (sn, tur başına)", title="Eğitim süresi")
    a1.set_yscale("log")
    a2.set(xlabel="Veri boyutu (olay)", ylabel="Skor (5-fold ortalaması)", title="Model başarısı", ylim=(0, 1))
    a1.legend(fontsize=7); a2.legend(fontsize=6, ncol=2)
    fig.tight_layout(); fig.savefig(REPORTS / "egitim_suresi.png", dpi=130); plt.close(fig)


if __name__ == "__main__":
    make_plots()
