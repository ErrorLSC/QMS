using System.Globalization;

namespace QMS.Web;

/// <summary>Weights and volumes as the pages write them: estimates, so no finer than they are.</summary>
public static class Freight
{
    public static string Kg(double kg) => string.Create(CultureInfo.InvariantCulture, $"{kg.ToString(kg < 10 ? "0.##" : kg < 100 ? "0.#" : "#,0", CultureInfo.InvariantCulture)} kg");

    /// <summary>Litres below a tenth of a cubic metre, else cubic metres.</summary>
    public static string Volume(double litres) => litres < 100
        ? $"{litres.ToString(litres < 10 ? "0.##" : "0.#", CultureInfo.InvariantCulture)} l" : $"{(litres / 1000).ToString("#,0.##", CultureInfo.InvariantCulture)} m³";
}
