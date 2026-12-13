$(document).ready(function () {
    $('input').attr('autocomplete', 'off');

    // Chỉ load list đăng kiểm khi đúng trang Inspection (có #grid_data).
    // Tránh gọi GetListInspection thừa trên ProcessingIsLoading / trang khác include inspection.js.
    if (document.getElementById("grid_data")) {
        _inspection.Init();
    }
    var input_vehicle_number = document.getElementById("input_vehicle_number");
    if (input_vehicle_number != null)
    input_vehicle_number.addEventListener("keyup", function (event) {
        _inspection.pageIndex = 1;
        _inspection.getlisst();
    });
    var input_type = document.getElementById("input_type");
    if (input_type != null)
    input_type.addEventListener('change', function () {
        _inspection.pageIndex = 1;
        _inspection.getlisst();
      });
    $(document).on('click', '.inspection-page-link', function () {
        if ($(this).hasClass('disabled') || $(this).hasClass('active')) return;
        _inspection.pageIndex = parseInt($(this).data('page'), 10) || 1;
        _inspection.getlisst();
    });
    $(document).on('change', '#inspection_page_size', function () {
        _inspection.pageSize = parseInt(this.value, 10) || 20;
        _inspection.pageIndex = 1;
        _inspection.getlisst();
    });

    $('#btn_import_inspection').on('click', function () {
        $('#inspection_import_file').val('').click();
    });
    $('#inspection_import_file').on('change', function () {
        if (this.files && this.files[0]) {
            _inspection.Import(this.files[0]);
        }
    });
    $('#btn_export_inspection').on('click', function () {
        _inspection.Export();
    });
    $('#inspection_import_alert_close').on('click', function () {
        $('#inspection_import_alert').hide();
    });
});
var _inspection = {
    pageIndex: 1,
    pageSize: 20,
    recentPlates: [],
    Init: function () {
        if (!document.getElementById("grid_data")) return;
        _inspection.LoadRecentPlates();
        _inspection.getlisst();
    },
    LoadRecentPlates: function () {
        try {
            _inspection.recentPlates = JSON.parse(sessionStorage.getItem('inspection_recent_plates') || '[]') || [];
        } catch (e) {
            _inspection.recentPlates = [];
        }
    },
    SaveRecentPlates: function (plates) {
        var unique = [];
        $.each(plates || [], function (_, plate) {
            var value = (plate || '').toString().toUpperCase().replace(/[^0-9A-Z\/]/g, '');
            if (value && unique.indexOf(value) < 0) unique.push(value);
        });
        _inspection.recentPlates = unique;
        try {
            sessionStorage.setItem('inspection_recent_plates', JSON.stringify(unique));
        } catch (e) { }
    },
    ShowAddOrUpdate: function (id, vehicleNumber) {
        var inspId = parseInt(id, 10) || 0;
        let title = `${inspId > 0 ? "Cập nhật" : "Thêm mới"} đăng kiểm`;
        let url = '/Inspection/AddOrUpdate';
        let param = { id: inspId };
        // Từ B2: bind sẵn biển số xe + khóa không cho sửa
        if (vehicleNumber) param.vehicleNumber = vehicleNumber;
        // Ưu tiên popup trên trang B2 (có thể trùng id với _Layout)
        var $popup = $('#Processing_Is_Loading_Chua_SL').closest('.cms-page').find('#magnific-popup-small');
        if (!$popup.length) $popup = $('#magnific-popup-small').first();
        $popup.addClass('is-insp-form');
        _magnific.OpenSmallPopup(title, url, param);
    },
    OnSave: function () {
        let Form = $('#form_inspection');
        Form.validate({
            rules: {
                "VehicleNumber": "required",
                "KlccWeight": "required",
                "ExpirationDate": "required",
            },
            messages: {
                "VehicleNumber": "Vui lòng nhập biển số xe",
                "KlccWeight": "Vui lòng nhập KLCC / KL kéo theo (E)",
                "ExpirationDate": "Vui lòng nhập ngày hết hạn đăng kiểm xe",
            }
        });

        if (!Form.valid()) { return; }


        // Biển số có thể disabled (bind từ B2) — vẫn lấy .val(); fallback hidden[name=VehicleNumber]
        var plateVal = ($('#VehicleNumber').val()
            || $('input[type="hidden"][name="VehicleNumber"]').val()
            || '').trim();
        let formData = {
            Id: $('#Id').val(),
            VehicleNumber: plateVal,
            ChassisNumber: $('#ChassisNumber').val(),
            TrailerNumber: $('#TrailerNumber').val(),
            TrailerWeight: ($('#TrailerWeight').val() || '0').replace(/,/g, ''),
            TrailerChassisNumber: $('#TrailerChassisNumber').val(),
            TrailerExpirationDate: $('#TrailerExpirationDate').val() || null,
            KlccWeight: ($('#KlccWeight').val() || '').replace(/,/g, ''),
            VehicleWeight: ($('#VehicleWeight').val() || '').replace(/,/g, ''),
            InspectionDate: $('#InspectionDate').val() || $('#ExpirationDate').val(),
            ExpirationDate: $('#ExpirationDate').val(),
            VehicleWeightMax: ($('#VehicleWeightMax').val() || '').replace(/,/g, ''),
        };

        let url = "/Inspection/SetUp";
        $.ajax({
            url: url,
            type: "POST",
            data: { model: formData },
            success: function (result) {
                if (result.status == 0) {
                    _inspection.SaveRecentPlates(
                        [$('#VehicleNumber').val()].concat(_inspection.recentPlates || [])
                    );
                    _msgalert.success(result.msg);
                    try { $.magnificPopup.close(); } catch (e) { }
                    // Trang Inspection: refresh list. B1–B6: SignalR InspectionUpdated cập nhật tại chỗ (không F5).
                    if (document.getElementById('grid_data') && typeof _inspection.getlisst === 'function') {
                        _inspection.getlisst();
                    }
                } else {
                    _msgalert.error(result.msg);
                }
            }
        });
    },
    getlisst: function () {
        if (!document.getElementById("grid_data")) return;

        var model = {
            VehicleNumber: $('#input_vehicle_number').val(),
            type: $('#input_type').val(),
            pageIndex: _inspection.pageIndex || 1,
            pageSize: _inspection.pageSize || 20,
            recentPlates: (_inspection.recentPlates || []).join(',')
        }
        $.ajax({
            url: "/Inspection/GetListInspection",
            type: "post",
            data: { searchModel: model },
            success: function (result) {
                $('#grid_data').html(result)
            },
            error: function (XMLHttpRequest, textStatus, errorThrown) {
                console.log("Status: " + textStatus);
            }
        });
    },
    Export: function () {
        var button = $('#btn_export_inspection').prop('disabled', true);
        if (typeof _global_function !== 'undefined') _global_function.AddLoading();
        $.ajax({
            url: "/Inspection/ExportExcel",
            type: "POST",
            data: {
                searchModel: {
                    VehicleNumber: $('#input_vehicle_number').val(),
                    type: $('#input_type').val()
                }
            },
            success: function (result) {
                if (result.isSuccess) {
                    _msgalert.success(result.message);
                    window.location.href = result.path;
                } else {
                    _msgalert.error(result.message || 'Xuất Excel thất bại');
                }
            },
            error: function () {
                _msgalert.error('Xuất Excel thất bại');
            },
            complete: function () {
                if (typeof _global_function !== 'undefined') _global_function.RemoveLoading();
                button.prop('disabled', false);
            }
        });
    },
    Import: function (file) {
        var name = (file.name || '').toLowerCase();
        if (name.slice(-5) !== '.xlsx') {
            _inspection.ShowImportAlert(false, 'Chỉ hỗ trợ file Excel định dạng .xlsx', [
                'Hàng 1 bắt buộc: STT, bien-so-xe, ngay-dang-kiem, ngay-het-han-dang-kiem, trong-luong-xe-theo-dang-kiem-kg. Tải file mẫu rồi điền từ hàng 2.'
            ]);
            return;
        }
        var formData = new FormData();
        formData.append('file', file);
        var button = $('#btn_import_inspection').prop('disabled', true);
        if (typeof _global_function !== 'undefined') _global_function.AddLoading();
        $.ajax({
            url: '/Inspection/Import',
            type: 'POST',
            data: formData,
            processData: false,
            contentType: false,
            success: function (result) {
                if (result.status == 0) {
                    var details = [];
                    if (result.updatedPlates && result.updatedPlates.length) {
                        details.push('Biển số đã cập nhật: ' + result.updatedPlates.join(', '));
                    }
                    if (result.insertedPlates && result.insertedPlates.length) {
                        details.push('Biển số thêm mới: ' + result.insertedPlates.join(', '));
                    }
                    var touched = (result.touchedPlates && result.touchedPlates.length)
                        ? result.touchedPlates.slice().reverse()
                        : [].concat(result.updatedPlates || [], result.insertedPlates || []).reverse();
                    _inspection.SaveRecentPlates(touched);
                    _inspection.pageIndex = 1;
                    _msgalert.success(result.msg);
                    if (details.length) {
                        _inspection.ShowImportAlert(true, result.msg, details);
                    } else {
                        $('#inspection_import_alert').hide();
                    }
                    _inspection.getlisst();
                } else {
                    _msgalert.error(result.msg);
                    _inspection.ShowImportAlert(false, result.msg, result.errors);
                }
            },
            error: function () {
                _msgalert.error('Import không thành công, vui lòng thử lại');
                _inspection.ShowImportAlert(false, 'Import không thành công, vui lòng thử lại', [
                    'Hàng 1 bắt buộc: STT, bien-so-xe, ngay-dang-kiem, ngay-het-han-dang-kiem, trong-luong-xe-theo-dang-kiem-kg. Tải file mẫu rồi điền từ hàng 2.'
                ]);
            },
            complete: function () {
                if (typeof _global_function !== 'undefined') _global_function.RemoveLoading();
                button.prop('disabled', false);
                $('#inspection_import_file').val('');
            }
        });
    },
    ShowImportAlert: function (isSuccess, title, items) {
        var box = $('#inspection_import_alert');
        if (!box.length) return;
        $('#inspection_import_alert_title').text(title || '');
        var list = $('#inspection_import_alert_list').empty();
        $.each(items || [], function (_, message) {
            if (message) list.append($('<li>').text(message));
        });
        list.toggle(list.children().length > 0);
        box.toggleClass('inspection-alert--success', !!isSuccess)
            .toggleClass('inspection-alert--error', !isSuccess)
            .show();
    }
}
