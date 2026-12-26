"""Feature vocabularies shared by the campaign generator and the CTR trainer.

The ad server accepts any string for these fields; values outside these lists
simply have no learned weight (they contribute 0 to the logit).
"""

DEVICE_TYPES = ["phone", "tablet", "desktop"]
COUNTRIES = ["US", "CA", "GB", "DE", "FR", "JP", "IN", "BR", "AU", "MX"]
AGE_BUCKETS = ["18-24", "25-34", "35-44", "45-54", "55+"]
PLACEMENTS = ["feed", "search", "banner", "interstitial"]
CATEGORIES = [
    "gaming", "retail", "finance", "travel", "news",
    "food", "fitness", "education", "entertainment", "auto",
]
