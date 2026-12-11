"""Operating limits of Colombia's grid (SIN).

All values are taken from CREG Resolution 025 of 1995, the Grid Code (Código de Redes),
Operation Code, numeral 5.1:
https://gestornormativo.creg.gov.co/gestor/entorno/docs/resolucion_creg_0025_1995.htm
"""

F_NOMINAL_HZ = 60.0
F_NORMAL_MIN_HZ = 59.80   # "su rango de variación de operación está entre 59.80 y 60.20 Hz"
F_NORMAL_MAX_HZ = 60.20
F_TRANSIENT_MIN_HZ = 57.5  # "No se permiten valores de frecuencia inferiores a 57,5 Hz durante los transitorios"

# Steady-state voltage, per unit of nominal, by nominal voltage (kV):
# 110/115/220/230 kV: 90 % to 110 %; 500 kV: 90 % to 105 %.
VOLTAGE_LIMITS_PU = {
    115.0: (0.90, 1.10),
    230.0: (0.90, 1.10),
    500.0: (0.90, 1.05),
}

# "No se permiten sobrecargas en las líneas ni en los transformadores": loading above 100 % of rated MVA.
MAX_LOADING_PCT = 100.0


def voltage_limits(nominal_kv: float) -> tuple[float, float]:
    try:
        return VOLTAGE_LIMITS_PU[float(nominal_kv)]
    except KeyError as exc:
        raise ValueError(f"no CREG voltage limits defined for {nominal_kv} kV") from exc
