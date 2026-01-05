
/* 1.1 Top zones par volume de trajets */
db.taxi_events.aggregate([
  {
    $group: {
      _id: "$pickup_borough_id",
      total_trips: { $sum: 1 }
    }
  },
  { $sort: { total_trips: -1 } }
]);

/* 1.2 Top zones par volume horaire */
db.taxi_events.aggregate([
  {
    $project: {
      borough: "$pickup_borough_id",
      hour: { $hour: "$pickup_datetime" }
    }
  },
  {
    $group: {
      _id: { borough: "$borough", hour: "$hour" },
      trips: { $sum: 1 }
    }
  },
  { $sort: { trips: -1 } }
]);

/* 1.3 Top zones par revenus horaires */
db.taxi_events.aggregate([
  {
    $project: {
      borough: "$pickup_borough_id",
      hour: { $hour: "$pickup_datetime" },
      revenue: "$total_amount"
    }
  },
  {
    $group: {
      _id: { borough: "$borough", hour: "$hour" },
      total_revenue: { $sum: "$revenue" }
    }
  },
  { $sort: { total_revenue: -1 } }
]);

/* 1.4 Distribution du nombre de passagers */
db.taxi_events.aggregate([
  {
    $group: {
      _id: "$passenger_count",
      trips: { $sum: 1 }
    }
  },
  { $sort: { _id: 1 } }
]);

/* 1.5 Détection de trajets anormaux */

/* Distance nulle */
db.taxi_events.find({
  trip_distance: 0
}).limit(10);

/* Vitesse excessive (>150 km/h) */
db.taxi_events.aggregate([
  {
    $project: {
      distance: "$trip_distance",
      duration_hours: {
        $divide: [
          { $subtract: ["$dropoff_datetime", "$pickup_datetime"] },
          1000 * 60 * 60
        ]
      }
    }
  },
  {
    $project: {
      speed_kmh: {
        $cond: [
          { $gt: ["$duration_hours", 0] },
          { $divide: ["$distance", "$duration_hours"] },
          0
        ]
      }
    }
  },
  {
    $match: { speed_kmh: { $gt: 150 } }
  }
]);

/********************************************************************/
/* MESURE DES PERFORMANCES                                       */
/********************************************************************/

/* 2.1 Temps d’ingestion batch */
var startBatch = new Date();
db.taxi_events_temp.countDocuments();
var endBatch = new Date();
print("Temps ingestion batch (ms) :", endBatch - startBatch);

/* 2.2 Temps d’ingestion streaming */
var startStream = new Date();
db.taxi_events.countDocuments();
var endStream = new Date();
print("Temps ingestion streaming (ms) :", endStream - startStream);

/* 2.3 Performance des requêtes analytiques */
db.taxi_events.explain("executionStats").aggregate([
  {
    $group: {
      _id: "$pickup_borough_id",
      trips: { $sum: 1 }
    }
  }
])