package ma.dimba.exercice2;

public class WeatherReading {

    private String station;
    private double temperature;
    private double humidity;

    public WeatherReading() {
    }

    public WeatherReading(String station, double temperature, double humidity) {
        this.station = station;
        this.temperature = temperature;
        this.humidity = humidity;
    }

    public String getStation() {
        return station;
    }

    public void setStation(String station) {
        this.station = station;
    }

    public double getTemperature() {
        return temperature;
    }

    public void setTemperature(double temperature) {
        this.temperature = temperature;
    }

    public double getHumidity() {
        return humidity;
    }

    public void setHumidity(double humidity) {
        this.humidity = humidity;
    }

    @Override
    public String toString() {
        return "WeatherReading{station='" + station + "', temperature=" + temperature + ", humidity=" + humidity + "}";
    }
}
