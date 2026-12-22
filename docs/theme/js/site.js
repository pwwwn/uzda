// Adds a language switch to the toolbar, mirrors the language onto <html lang>,
// and gives the landing page a proper document title.
(function () {
    function rawFile() {
        var file = location.pathname.split("/").pop();
        return /\.html$/.test(file) ? file : "index.html";
    }

    function addLangSwitch() {
        var inRu = /\/ru\//.test(location.pathname);
        var file = rawFile();

        // print.html and 404.html are generated only at the site root.
        var target = file === "print.html" || file === "404.html" ? "index.html" : file;

        if (file === "index.html") {
            document.title = inRu ? "Uzda — документация" : "Uzda";
        }
        if (inRu) {
            document.documentElement.lang = "ru";
        }

        var buttons = document.querySelector(".right-buttons");
        if (!buttons) {
            return;
        }

        var link = document.createElement("a");
        link.id = "lang-switch";
        link.rel = "alternate";
        link.hreflang = inRu ? "en" : "ru";
        link.href = inRu ? "../" + target : "ru/" + target;
        link.textContent = inRu ? "English" : "Русский";
        link.title = inRu ? "Read this page in English" : "Читать эту страницу по-русски";
        buttons.prepend(link);
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", addLangSwitch);
    } else {
        addLangSwitch();
    }
})();
