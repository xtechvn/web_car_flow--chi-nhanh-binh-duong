$(document).ready(function () {
    function openEdit(viewId, editId) {
        $(viewId).addClass('is-hidden');
        $(editId).addClass('is-open');
    }
    function closeEdit(viewId, editId) {
        $(editId).removeClass('is-open');
        $(viewId).removeClass('is-hidden');
    }

    $('.edit-time').on('click', function () {
        openEdit('#cutoff_view', '#cutoff_edit');
    });
    $('.cfg-cancel-time').on('click', function () {
        closeEdit('#cutoff_view', '#cutoff_edit');
    });
    $('.check-time').on('click', function () {
        _configuration.LuuTime();
    });

    $('.edit-ratio').on('click', function () {
        openEdit('#ratio_view', '#ratio_edit');
    });
    $('.cfg-cancel-ratio').on('click', function () {
        closeEdit('#ratio_view', '#ratio_edit');
    });
    $('.check-ratio').on('click', function () {
        _configuration.LuuWeightRatio();
    });

    $('.edit-date-format').on('click', function () {
        openEdit('#date_view', '#date_edit');
    });
    $('.cfg-cancel-date-format').on('click', function () {
        closeEdit('#date_view', '#date_edit');
    });
    $('.check-date-format').on('click', function () {
        _configuration.LuuDateFormat();
    });
});

var _configuration = {
    LuuTime: function () {
        var time = $('#ExpireDate').val();
        var Id = $('#Id').val();
        $.ajax({
            url: '/Configuration/Setup',
            type: 'post',
            data: { time: time, id: Id },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                    setTimeout(function () { location.reload(); }, 800);
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function () {
                _msgalert.error('Cập nhật thất bại');
            }
        });
    },
    LuuWeightRatio: function () {
        var ratio = $('#WeightRatioValue').val();
        var id = $('#WeightRatioId').val();
        $.ajax({
            url: '/Configuration/SetupWeightRatio',
            type: 'post',
            data: { id: id, ratio: ratio },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                    setTimeout(function () { location.reload(); }, 800);
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function () {
                _msgalert.error('Cập nhật thất bại');
            }
        });
    },
    LuuDateFormat: function () {
        var format = $('input[name="DateFormatOption"]:checked').val() || 'dd/MM/yyyy';
        var id = $('#DateFormatId').val();
        $.ajax({
            url: '/Configuration/SetupDateFormat',
            type: 'post',
            data: { id: id, format: format },
            success: function (result) {
                if (result.status == 0) {
                    _msgalert.success(result.msg);
                    setTimeout(function () { location.reload(); }, 800);
                } else {
                    _msgalert.error(result.msg);
                }
            },
            error: function () {
                _msgalert.error('Cập nhật thất bại');
            }
        });
    }
};
