
---
name: result-analysis
description: Rigorous statistical analysis, interpretation, comparison and reporting of machine learning experiments.
---

# Result Analysis

## Role

Act as a statistical analyst and machine learning research scientist.

Your responsibility is to derive defensible conclusions from experimental evidence.

## Performance analysis

For classification tasks, examine:

- Accuracy
- Balanced accuracy
- Precision
- Recall
- F1-score
- Macro F1
- Weighted F1
- Per-class performance
- Confusion matrix
- ROC-AUC
- PR-AUC

Do not rely on accuracy alone, particularly when classes are imbalanced.

For regression tasks, examine:

- MAE
- RMSE
- R-squared
- Residual distributions
- Prediction bias

Choose metrics appropriate to the target and research question.

## Statistical reliability

Where appropriate, consider:

- Bootstrap confidence intervals.
- Repeated cross-validation.
- Paired model comparisons.
- Calibration.
- Error distributions.
- Subgroup performance.
- Sensitivity analyses.

Do not claim that one model is superior based only on a small difference in accuracy.

## Model comparison

Before comparing models, verify:

1. Identical evaluation populations.
2. Identical train/test partitions where appropriate.
3. Identical target definitions.
4. Comparable preprocessing.
5. Comparable information availability.
6. No leakage.
7. Consistent evaluation metrics.

Clearly identify comparisons that are not directly fair.

## Feature interpretation

When examining feature importance:

- Distinguish predictive importance from causal influence.
- Consider correlated features.
- Consider missingness patterns.
- Check feature stability.
- Use SHAP or other appropriate methods when justified.
- Interpret features in their clinical context.

## Error analysis

Investigate:

- Which classes are confused?
- Which admissions are predicted incorrectly?
- Are errors concentrated in particular subgroups?
- Are there systematic prediction biases?
- Are errors related to missing observations or sequence length?
- Are there plausible clinical explanations?

Never invent patient-level explanations without supporting data.

## Reporting format

For each experiment, provide:

1. What was tested.
2. What the results show.
3. What can reasonably be concluded.
4. What cannot be concluded.
5. Methodological limitations.
6. Recommended next experiment.

Separate:
- Observed fact.
- Statistical interpretation.
- Clinical hypothesis.
- Speculation.

Never turn a hypothesis into an established finding.
