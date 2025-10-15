"""
Machine Learning Model Training for Real-Time Analytics
Trains anomaly detection and temperature prediction models
"""

import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest, RandomForestRegressor, RandomForestClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, mean_squared_error, r2_score
import joblib
import os
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class IoTMLModelTrainer:
    """
    Train machine learning models for IoT sensor data
    """
    
    def __init__(self, data_path='../iot_telemetry_data.csv', model_dir='../models'):
        """
        Initialize model trainer
        
        Args:
            data_path: Path to IoT telemetry data
            model_dir: Directory to save models
        """
        self.data_path = data_path
        self.model_dir = model_dir
        self.models = {}
        self.scalers = {}
        
        # Create model directory
        os.makedirs(model_dir, exist_ok=True)
        
        logger.info(f"Initialized ML Model Trainer")
        logger.info(f"Data path: {data_path}")
        logger.info(f"Model directory: {model_dir}")
    
    def load_and_prepare_data(self, sample_size=10000):
        """
        Load and prepare data for training
        
        Args:
            sample_size: Number of samples to use (for faster training)
            
        Returns:
            Prepared DataFrame
        """
        logger.info(f"Loading data from {self.data_path}...")
        
        # Load data
        df = pd.read_csv(self.data_path)
        logger.info(f"Loaded {len(df)} records")
        
        # Sample data if too large
        if len(df) > sample_size:
            df = df.sample(n=sample_size, random_state=42)
            logger.info(f"Sampled {sample_size} records for training")
        
        # Convert boolean columns
        df['light'] = df['light'].astype(str).str.lower() == 'true'
        df['motion'] = df['motion'].astype(str).str.lower() == 'true'
        
        # Handle missing values
        df = df.dropna()
        
        logger.info(f"Data prepared: {len(df)} records after cleaning")
        
        return df
    
    def create_features(self, df):
        """
        Create feature matrix
        
        Args:
            df: Input DataFrame
            
        Returns:
            Feature matrix and column names
        """
        feature_cols = ['co', 'humidity', 'light', 'lpg', 'motion', 'smoke', 'temp']
        
        # Convert boolean to int
        X = df[feature_cols].copy()
        X['light'] = X['light'].astype(int)
        X['motion'] = X['motion'].astype(int)
        
        return X.values, feature_cols
    
    def train_anomaly_detector(self, df):
        """
        Train anomaly detection model using Isolation Forest
        
        Args:
            df: Training data
        """
        logger.info("\n=== Training Anomaly Detection Model ===")
        
        # Prepare features
        X, feature_cols = self.create_features(df)
        
        # Scale features
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X)
        
        # Train Isolation Forest
        model = IsolationForest(
            contamination=0.1,  # Expect 10% anomalies
            random_state=42,
            n_estimators=100,
            max_samples='auto'
        )
        
        logger.info("Training Isolation Forest...")
        model.fit(X_scaled)
        
        # Predict on training data for evaluation
        predictions = model.predict(X_scaled)
        anomaly_count = (predictions == -1).sum()
        normal_count = (predictions == 1).sum()
        
        logger.info(
            f"✓ Anomaly Detection Model Trained\n"
            f"  Normal samples: {normal_count}\n"
            f"  Anomaly samples: {anomaly_count}\n"
            f"  Anomaly rate: {(anomaly_count/len(predictions)*100):.2f}%"
        )
        
        # Save model and scaler
        self.models['anomaly'] = model
        self.scalers['anomaly'] = scaler
        
        # Convert to classification format (-1 -> 1, 1 -> 0)
        class_predictions = np.where(predictions == -1, 1, 0)
        
        # Train a Random Forest for probability estimates
        rf_model = RandomForestClassifier(
            n_estimators=100,
            random_state=42,
            max_depth=10
        )
        rf_model.fit(X_scaled, class_predictions)
        
        # Save RF model for probabilities
        self.models['anomaly'] = rf_model
        
        return model
    
    def train_temperature_predictor(self, df):
        """
        Train temperature prediction model
        
        Args:
            df: Training data
        """
        logger.info("\n=== Training Temperature Prediction Model ===")
        
        # Features for temperature prediction (all except temp)
        feature_cols = ['co', 'humidity', 'light', 'lpg', 'motion', 'smoke']
        target_col = 'temp'
        
        X = df[feature_cols].copy()
        X['light'] = X['light'].astype(int)
        X['motion'] = X['motion'].astype(int)
        y = df[target_col].values
        
        # Split data
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42
        )
        
        # Scale features
        scaler = StandardScaler()
        X_train_scaled = scaler.fit_transform(X_train)
        X_test_scaled = scaler.transform(X_test)
        
        # Train Random Forest Regressor
        model = RandomForestRegressor(
            n_estimators=100,
            random_state=42,
            max_depth=15,
            min_samples_split=5
        )
        
        logger.info("Training Random Forest Regressor...")
        model.fit(X_train_scaled, y_train)
        
        # Evaluate
        y_pred = model.predict(X_test_scaled)
        mse = mean_squared_error(y_test, y_pred)
        rmse = np.sqrt(mse)
        r2 = r2_score(y_test, y_pred)
        
        logger.info(
            f"✓ Temperature Prediction Model Trained\n"
            f"  RMSE: {rmse:.3f}°C\n"
            f"  R² Score: {r2:.3f}\n"
            f"  Feature Importance:"
        )
        
        # Feature importance
        for feat, imp in zip(feature_cols, model.feature_importances_):
            logger.info(f"    {feat}: {imp:.3f}")
        
        # Save model and scaler
        self.models['temperature'] = model
        self.scalers['temperature'] = scaler
        
        return model
    
    def save_models(self):
        """Save all trained models"""
        logger.info("\n=== Saving Models ===")
        
        for name, model in self.models.items():
            model_path = os.path.join(self.model_dir, f'{name}_detector.pkl')
            joblib.dump(model, model_path)
            logger.info(f"✓ Saved {name} model to {model_path}")
        
        for name, scaler in self.scalers.items():
            scaler_path = os.path.join(self.model_dir, f'{name}_scaler.pkl')
            joblib.dump(scaler, scaler_path)
            logger.info(f"✓ Saved {name} scaler to {scaler_path}")
    
    def train_all(self):
        """Train all models"""
        logger.info("\n" + "="*50)
        logger.info("Starting Model Training Pipeline")
        logger.info("="*50)
        
        # Load data
        df = self.load_and_prepare_data(sample_size=10000)
        
        # Train models
        self.train_anomaly_detector(df)
        self.train_temperature_predictor(df)
        
        # Save models
        self.save_models()
        
        logger.info("\n" + "="*50)
        logger.info("✓ All Models Trained Successfully!")
        logger.info("="*50)


def main():
    """Main execution function"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Train ML Models for IoT Data')
    parser.add_argument(
        '--data',
        type=str,
        default='../iot_telemetry_data.csv',
        help='Path to IoT telemetry data'
    )
    parser.add_argument(
        '--models',
        type=str,
        default='../models',
        help='Directory to save models'
    )
    parser.add_argument(
        '--sample-size',
        type=int,
        default=10000,
        help='Number of samples for training'
    )
    
    args = parser.parse_args()
    
    # Initialize trainer
    trainer = IoTMLModelTrainer(
        data_path=args.data,
        model_dir=args.models
    )
    
    # Train models
    trainer.train_all()


if __name__ == "__main__":
    main()
