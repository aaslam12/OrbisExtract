using OrbisExtract.App.Localization;

namespace OrbisExtract.App;

public static class AppLicense
{
    public static string Current => AppLanguage.IsEnglish
        ? "OrbisExtract is licensed under the GNU General Public License, version 3 only."
        : "O OrbisExtract é distribuído sob a Licença Pública Geral GNU, somente versão 3.";
}
