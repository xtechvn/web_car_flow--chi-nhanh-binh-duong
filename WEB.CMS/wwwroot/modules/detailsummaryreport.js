$(document).ready(function () {
    _detail_summary_report.init();
    var plateTimer = null;
    $('#vehicleNumber').on('keyup', function (event) {
        if (event.key === 'Enter') {
            event.preventDefault();
            _detail_summary_report.refresh();
            return;
        }
        clearTimeout(plateTimer);
        plateTimer = setTimeout(function () {
            _detail_summary_report.refresh();
        }, 300);
    });
});
let revenuChartInstance = null;
var _detail_summary_report = {
    _lastFrom: null,
    _lastTo: null,
    init: function () {
        _detail_summary_report.applyRange(null, null);
    },
    buildModel: function (fromDate, toDate) {
        return {
            FromDate: fromDate,
            ToDate: toDate,
            LoadType: $('#loadType').val(),
            VehicleNumber: $.trim($('#vehicleNumber').val() || '')
        };
    },
    applyRange: function (fromDate, toDate) {
        _detail_summary_report._lastFrom = fromDate;
        _detail_summary_report._lastTo = toDate;
        _detail_summary_report.GetDailyStatistics(_detail_summary_report.buildModel(fromDate, toDate));
    },
    refresh: function () {
        _detail_summary_report.GetDailyStatistics(
            _detail_summary_report.buildModel(_detail_summary_report._lastFrom, _detail_summary_report._lastTo)
        );
    },
    Seach: function () {
        var text = $('#date_time_Car').val();
        var parse_value = text.split(' ')[0].split('-');
        var datetime = parse_value[2] + '/' + parse_value[1] + '/' + parse_value[0];
        _detail_summary_report.applyRange(datetime, datetime);
    },
    GetDailyStatistics: function (model) {
        $.ajax({
            url: "/SummaryReport/DailyStatistics",
            type: "post",
            data: { SearchModel: model },
            success: function (result) {
                $('#Grid-DailyStatistics').html(result);
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    getDateRangeBySelect: function () {
        const value = document.getElementById("Time").value;
        const now = new Date();
        let fromDate, toDate;

        function startOfDay(date) {
            return new Date(date.getFullYear(), date.getMonth(), date.getDate(), 0, 0, 0).toLocaleDateString("en-GB");
        }
        function endOfDay(date) {
            return new Date(date.getFullYear(), date.getMonth(), date.getDate(), 23, 59, 59).toLocaleDateString("en-GB");
        }

        switch (value) {
            case "1":
                fromDate = startOfDay(now);
                toDate = endOfDay(now);
                break;
            case "2":
                const yesterday = new Date(now);
                yesterday.setDate(now.getDate() - 1);
                fromDate = startOfDay(yesterday);
                toDate = endOfDay(yesterday);
                break;
            case "3":
                const day = now.getDay() === 0 ? 7 : now.getDay();
                fromDate = startOfDay(new Date(now.getFullYear(), now.getMonth(), now.getDate() - (day - 1)));
                toDate = endOfDay(now);
                break;
            case "4":
                const lastWeek = new Date(now);
                const lastWeekDay = lastWeek.getDay() === 0 ? 7 : lastWeek.getDay();
                lastWeek.setDate(now.getDate() - lastWeekDay - 6);
                fromDate = startOfDay(lastWeek);
                const toLastWeek = new Date(lastWeek);
                toLastWeek.setDate(lastWeek.getDate() + 6);
                toDate = endOfDay(toLastWeek);
                break;
            case "5":
                fromDate = startOfDay(new Date(now.getFullYear(), now.getMonth(), 1));
                toDate = endOfDay(new Date(now.getFullYear(), now.getMonth() + 1, 0));
                break;
            case "6":
                const lastMonth = now.getMonth() - 1;
                const year = lastMonth < 0 ? now.getFullYear() - 1 : now.getFullYear();
                const month = (lastMonth + 12) % 12;
                fromDate = startOfDay(new Date(year, month, 1));
                toDate = endOfDay(new Date(year, month + 1, 0));
                break;
            default:
                fromDate = null;
                toDate = null;
        }
        _detail_summary_report.applyRange(fromDate, toDate);
    },
    Export: function () {
        var model = _detail_summary_report.buildModel(_detail_summary_report._lastFrom, _detail_summary_report._lastTo);
        $('#btnExport').prop('disabled', true);
        _global_function.AddLoading();
        $.ajax({
            url: "/SummaryReport/ExportExcel",
            type: "Post",
            data: { SearchModel: model },
            success: function (result) {
                _global_function.RemoveLoading();
                $('#btnExport').prop('disabled', false);
                if (result.isSuccess) {
                    _msgalert.success(result.message);
                    window.location.href = result.path;
                } else {
                    _msgalert.error(result.message);
                }
                $('#icon-export').removeClass('fa-spinner fa-pulse');
                $('#icon-export').addClass('fa-file-excel-o');
            }
        });
    },
};
