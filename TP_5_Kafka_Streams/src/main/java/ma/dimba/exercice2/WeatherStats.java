package ma.dimba.exercice2;


public class WeatherStats {

    private long count;
    private double sumTemperature;
    private double sumHumidity;

    public WeatherStats() {
        this.count = 0;
        this.sumTemperature = 0.0;
        this.sumHumidity = 0.0;
    }

    public WeatherStats(long count, double sumTemperature, double sumHumidity) {
        this.count = count;
        this.sumTemperature = sumTemperature;
        this.sumHumidity = sumHumidity;
    }


    public WeatherStats add(WeatherReading reading) {
        return new WeatherStats(
                this.count + 1,
                this.sumTemperature + reading.getTemperature(),
                this.sumHumidity + reading.getHumidity()
        );
    }

    public double avgTemperature() {
        return count == 0 ? 0.0 : sumTemperature / count;
    }

    public double avgHumidity() {
        return count == 0 ? 0.0 : sumHumidity / count;
    }

    public long getCount() {
        return count;
    }

    public void setCount(long count) {
        this.count = count;
    }

    public double getSumTemperature() {
        return sumTemperature;
    }

    public void setSumTemperature(double sumTemperature) {
        this.sumTemperature = sumTemperature;
    }

    public double getSumHumidity() {
        return sumHumidity;
    }

    public void setSumHumidity(double sumHumidity) {
        this.sumHumidity = sumHumidity;
    }
}
