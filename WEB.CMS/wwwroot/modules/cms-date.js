/**
 * Format ngày toàn CMS theo window.__CMS_DATE_FORMAT (dd/MM/yyyy | dd/MM/yy).
 * Inject từ _Layout sau khi load cấu hình DATE_DISPLAY_FORMAT.
 */
(function (w) {
    'use strict';
    w.__CMS_DATE_FORMAT = w.__CMS_DATE_FORMAT || 'dd/MM/yyyy';

    function pad(n) {
        return String(n).padStart(2, '0');
    }

    function toDate(value) {
        if (value == null || value === '') return null;
        if (value instanceof Date) return isNaN(value.getTime()) ? null : value;
        var d = new Date(value);
        return isNaN(d.getTime()) ? null : d;
    }

    w.cmsFmtDate = function (value) {
        var date = toDate(value);
        if (!date) return '';
        var dd = pad(date.getDate());
        var mm = pad(date.getMonth() + 1);
        var yyyy = date.getFullYear();
        var yy = String(yyyy).slice(-2);
        return w.__CMS_DATE_FORMAT === 'dd/MM/yy'
            ? (dd + '/' + mm + '/' + yy)
            : (dd + '/' + mm + '/' + yyyy);
    };

    w.cmsFmtDateTime = function (value) {
        var date = toDate(value);
        if (!date) return '';
        return pad(date.getHours()) + ':' + pad(date.getMinutes()) + ' ' + w.cmsFmtDate(date);
    };
})(window);
