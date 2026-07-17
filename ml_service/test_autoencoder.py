import torch
import numpy as np
from autoencoder import TradeAutoencoder, EMAThreshold, INPUT_FEATURES

def test_forward_shape():
    model = TradeAutoencoder()
    x = torch.randn(5, INPUT_FEATURES)
    out = model(x)
    assert out.shape == x.shape, f"expected {x.shape}, got {out.shape}"
    print("PASS: forward pass preserves shape", out.shape)

def test_latent_bottleneck():
    model = TradeAutoencoder()
    x = torch.randn(3, INPUT_FEATURES)
    z = model.encoder(x)
    assert z.shape == (3, 2), f"expected (3,2) latent, got {z.shape}"
    print("PASS: latent space is 2-dimensional", z.shape)

def train_model_helper():
    """Helper function to train the model and return it alongside the center data."""
    torch.manual_seed(0)
    model = TradeAutoencoder()
    opt = torch.optim.Adam(model.parameters(), lr=0.01)

    normal_center = torch.randn(INPUT_FEATURES)
    normal_data = normal_center + 0.05 * torch.randn(200, INPUT_FEATURES)

    losses = []
    for epoch in range(150):
        opt.zero_grad()
        err = model.reconstruction_error(normal_data)
        loss = err.mean()
        loss.backward()
        opt.step()
        losses.append(loss.item())

    assert losses[-1] < losses[0] * 0.5, f"loss did not drop enough: {losses[0]:.4f} -> {losses[-1]:.4f}"
    return model, normal_center

def test_training_reduces_reconstruction_error():
    # Simply run the helper to assert that the training logic works
    train_model_helper()
    print("PASS: training reduced loss")

def test_anomaly_flagged_after_training():
    # Call the helper to get the initialized model and data
    model, normal_center = train_model_helper()
    model.eval()

    ema = EMAThreshold(alpha=0.1, warmup=10)
    flagged_normal = 0
    flagged_anomaly = 0

    with torch.no_grad():
        for _ in range(40):
            x = normal_center + 0.05 * torch.randn(1, INPUT_FEATURES)
            loss = model.reconstruction_error(x).item()
            is_anom, _ = ema.update_and_check(loss)
            if is_anom:
                flagged_normal += 1

        for _ in range(20):
            x = normal_center + 5.0 * torch.randn(1, INPUT_FEATURES) 
            loss = model.reconstruction_error(x).item()
            is_anom, thresh = ema.update_and_check(loss)
            if is_anom:
                flagged_anomaly += 1

    print(f"Normal trades false-flagged: {flagged_normal}/40")
    print(f"Anomalous trades correctly flagged: {flagged_anomaly}/20")
    assert flagged_normal <= 3, "too many false positives on normal trades"
    assert flagged_anomaly >= 15, "anomaly detector failed to catch injected anomalies"
    print("PASS: EMA thresholding separates normal vs anomalous trades")

if __name__ == "__main__":
    test_forward_shape()
    test_latent_bottleneck()
    test_training_reduces_reconstruction_error()
    test_anomaly_flagged_after_training()
    print("\nALL TESTS PASSED")