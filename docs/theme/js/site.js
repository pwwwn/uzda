// Keep the mdBook title as a reliable link to the current language's home page.
(function () {
    "use strict";

    function init() {
        // mdBook persists a visitor's theme choice and otherwise overrides the site's Rust theme.
        try {
            window.localStorage.setItem("mdbook-theme", "rust");
        } catch (error) {
            // The page still uses the Rust theme when storage is unavailable.
        }
        document.documentElement.classList.remove("light", "coal", "navy", "ayu");
        document.documentElement.classList.add("rust");

        var themeToggle = document.getElementById("mdbook-theme-toggle");
        var themeMenu = document.getElementById("mdbook-theme-list");
        if (themeToggle) themeToggle.remove();
        if (themeMenu) themeMenu.remove();

        var path = window.location.pathname;
        var inRu = /\/ru\//.test(path);
        var file = path.split("/").pop();
        var bookRoot = path.replace(/(?:ru\/)?(?:[^/]+\.html)?$/, "");
        var title = document.querySelector("#mdbook-menu-bar .menu-title");

        if (title) {
            var home = document.createElement("a");
            home.href = bookRoot + (inRu ? "ru/index.html" : "index.html");
            home.textContent = title.textContent.trim();
            home.setAttribute("aria-label", inRu ? "Uzda — главная страница документации" : "Uzda documentation home");
            title.replaceChildren(home);
        }

        var target = file && /\.html$/.test(file) ? file : "index.html";
        if (target === "print.html" || target === "404.html") target = "index.html";
        if (target === "index.html") {
            document.title = inRu
                ? "Uzda — декларативный конструктор LLM-харнессов"
                : "Uzda — Declarative LLM Harness Runtime";
        }

        document.documentElement.lang = inRu ? "ru" : "en";
        var buttons = document.querySelector(".right-buttons");
        if (!buttons || document.getElementById("lang-switch")) return;

        var link = document.createElement("a");
        link.id = "lang-switch";
        link.rel = "alternate";
        link.hreflang = inRu ? "en" : "ru";
        link.href = bookRoot + (inRu ? target : "ru/" + target);
        link.textContent = inRu ? "English" : "Русский";
        link.title = inRu ? "Read this page in English" : "Читать эту страницу по-русски";
        buttons.prepend(link);
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", init, { once: true });
    } else {
        init();
    }
})();
