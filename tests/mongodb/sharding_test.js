use nyc_taxi

// Distribution globale
db.taxi_events.getShardDistribution()

// Distribution par borough
db.taxi_events.aggregate([
  {
    $group: {
      _id: "$pickup_borough_id",
      total: { $sum: 1 }
    }
  }
])