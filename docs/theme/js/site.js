// Adds a language switch to the toolbar and mirrors the language onto <html lang>.
(function () {
    function currentFile() {
        var file = location.pathname.split("/").pop();
        if (!/\.html$/.test(file)) {
            return "index.html";
        }
        // print.html and 404.html are generated only at the site root.
        if (file === "print.html" || file === "404.html") {
            return "index.html";
        }
        return file;
    }

    function addLangSwitch() {
        var inRu = /\/ru\//.test(location.pathname);
        var buttons = document.querySelector(".right-buttons");
        if (!buttons) {
            return;
        }
        if (inRu) {
            document.documentElement.lang = "ru";
        }

        var link = document.createElement("a");
        link.id = "lang-switch";
        link.rel = "alternate";
        link.hreflang = inRu ? "en" : "ru";
        link.href = inRu ? "../" + currentFile() : "ru/" + currentFile();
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
