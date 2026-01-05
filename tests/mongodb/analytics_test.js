use nyc_taxi

// Top zones
db.taxi_events.aggregate([
  { $group: { _id: "$pickup_borough_id", trips: { $sum: 1 } } },
  { $sort: { trips: -1 } },
  { $limit: 5 }
])

// Activité par heure
db.taxi_events.aggregate([
  {
    $group: {
      _id: { $hour: "$pickup_datetime" },
      trips: { $sum: 1 }
    }
  },
  { $sort: { "_id": 1 } }
])