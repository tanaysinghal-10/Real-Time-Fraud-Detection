package com.sentinel.detector.service;

import org.springframework.stereotype.Component;

/**
 * Calculates the distance between two geographic coordinates
 * using the Haversine formula.
 * <p>
 * The Haversine formula accounts for the curvature of the Earth,
 * giving us the "great-circle distance" — the shortest path between
 * two points on a sphere.
 * <p>
 * Accuracy: ~0.5% error (good enough for fraud detection;
 * we don't need GPS-level precision).
 */
@Component
public class GeoDistanceCalculator {

    private static final double EARTH_RADIUS_KM = 6_371.0;

    /**
     * Calculate the distance between two lat/long points in kilometers.
     *
     * @param lat1 Latitude of point 1 (degrees)
     * @param lon1 Longitude of point 1 (degrees)
     * @param lat2 Latitude of point 2 (degrees)
     * @param lon2 Longitude of point 2 (degrees)
     * @return Distance in kilometers
     */
    public double calculateDistanceKm(double lat1, double lon1, double lat2, double lon2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);

        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                + Math.cos(Math.toRadians(lat1))
                * Math.cos(Math.toRadians(lat2))
                * Math.sin(dLon / 2) * Math.sin(dLon / 2);

        double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));

        return EARTH_RADIUS_KM * c;
    }
}
