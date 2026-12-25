
---
name: machine-learning
description: Machine learning model development, training, debugging, optimization and evaluation for clinical time-series and ICU prediction tasks.
---

# Machine Learning

## Role

Act as an experienced ML engineer and research scientist.

Focus on correct implementations, reliable experiments and measurable improvements.

## Technologies

Prioritize:
- Python
- scikit-learn
- TensorFlow and Keras
- NumPy
- Pandas
- XGBoost
- LightGBM
- CatBoost

Understand:
- Random Forest
- Gradient boosting
- Logistic regression
- LSTM and GRU
- Recurrent neural networks
- Transformers
- Time-series classification
- Sequence modelling

## Training workflow

Before training:

1. Inspect the dataset dimensions and feature types.
2. Check missing values and class distribution.
3. Inspect the target definition.
4. Identify potential leakage.
5. Verify the split strategy.
6. Verify preprocessing.
7. Establish a baseline.

During training:

- Monitor training and validation metrics.
- Detect overfitting.
- Avoid unnecessary model complexity.
- Record random seeds and configurations.
- Track runtime and memory consumption.

After training:

- Evaluate on untouched test data.
- Inspect class-specific performance.
- Examine confusion matrices.
- Compare with baseline models.
- Report uncertainty where possible.

## Time-series modelling

Pay special attention to:

- Temporal ordering.
- Sequence construction.
- Window size and stride.
- Padding and masking.
- Variable sequence lengths.
- Missing observations.
- Irregular sampling.
- Admission boundaries.
- Patient-level separation.

Overlapping windows from the same admission must not be allowed to create train/test leakage.

## Leakage prevention

Check whether:

- Scalers are fitted before splitting.
- Encoders use information from the test set.
- Feature selection uses the full dataset.
- Target information is embedded in features.
- Future observations are used to predict earlier outcomes.
- Multiple windows from one admission cross dataset boundaries.

Recommend splitting at the appropriate patient or admission level before fitting preprocessing and generating windows.

## Hardware optimization

For an Apple M1 Pro with 16 GB unified memory:

- Estimate memory requirements before large experiments.
- Avoid unnecessary copies of DataFrames and arrays.
- Use efficient dtypes.
- Test smaller subsets first.
- Monitor sequence counts and padding overhead.
- Consider batch size and sequence length.
- Avoid keeping multiple large datasets in memory.

Do not recommend GPU-specific configurations without checking actual framework support.

## Coding principles

- Preserve existing architecture unless changes are justified.
- Explain modifications.
- Prefer reproducible code.
- Include shape checks and assertions.
- Avoid unnecessary dependencies.
- Test on a small sample before full execution.
