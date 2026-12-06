package org.apache.kafka.connect.converters.payloadcrypto.examples.json;

import java.util.Objects;

/** POJO for the Confluent JSON / JSON Schema serdes. */
public class TrainPosition {

    private String trainNumber;
    private double lat;
    private double lon;

    public TrainPosition() {
    }

    public TrainPosition(String trainNumber, double lat, double lon) {
        this.trainNumber = trainNumber;
        this.lat = lat;
        this.lon = lon;
    }

    public String getTrainNumber() {
        return trainNumber;
    }

    public void setTrainNumber(String trainNumber) {
        this.trainNumber = trainNumber;
    }

    public double getLat() {
        return lat;
    }

    public void setLat(double lat) {
        this.lat = lat;
    }

    public double getLon() {
        return lon;
    }

    public void setLon(double lon) {
        this.lon = lon;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof TrainPosition t && Objects.equals(trainNumber, t.trainNumber)
                && lat == t.lat && lon == t.lon;
    }

    @Override
    public int hashCode() {
        return Objects.hash(trainNumber, lat, lon);
    }

    @Override
    public String toString() {
        return "TrainPosition[" + trainNumber + " @ " + lat + "," + lon + "]";
    }
}
