# Rapport LaTeX — SahlPay

```
overleaf/
├── rapport.tex      source du rapport (Parties 1 à 6, diagrammes en TikZ)
└── images/          logo EMSI + captures d'écran
    ├── p2_*.png, p3_*.png   captures du jalon 1 (Spark UI, MinIO, sorties des scripts)
    ├── master_ui*.png, sui_*.png   Spark Master et Spark UI (Structured Streaming, Jobs) — exécution du 01/12/2026
    ├── minio_*.png          console MinIO (bucket lake, Bronze, Silver, Gold, _delta_log, offsets)
    ├── term_*.png           sorties réelles des commandes (outputs/), rendues en fenêtre de terminal
    ├── dashboard_*.png      tableau de bord conformité
    └── part6_subgraph_suspect.png
```

## Compiler

- **Overleaf** : importer `rapport_SahlPay_overleaf.zip` (New Project > Upload Project), compilateur pdfLaTeX.
- **Local** (MiKTeX ou TeX Live) : `pdflatex rapport.tex` deux fois.

## Remarque

Le sujet limite le rapport à 10 pages ; cette version détaillée en fait davantage à cause des captures.
Pour une version courte, garder une capture par preuve obligatoire (chapitre « Récapitulatif des preuves »)
et déplacer les autres en annexe.
