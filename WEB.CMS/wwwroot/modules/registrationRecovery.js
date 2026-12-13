$(document).ready(function () {
    _registration_recovery.init();
});

// Xe đăng ký online chưa vào danh sách CMS: icon nhấp nháy + lightbox đồng bộ
var _registration_recovery = {
    pollInterval: 30000,
    timer: null,

    init: function () {
        $('#reg-recovery-icon').on('click', function () {
            _registration_recovery.Open();
        });
        _registration_recovery.RefreshCount();
        _registration_recovery.timer = setInterval(_registration_recovery.RefreshCount, _registration_recovery.pollInterval);
    },

    RefreshCount: function () {
        $.ajax({
            url: '/RegistrationRecovery/Count',
            type: 'get',
            cache: false,
            success: function (result) {
                _registration_recovery.SetCount(result && result.count ? result.count : 0);
            }
        });
    },

    SetCount: function (count) {
        var icon = $('#reg-recovery-icon');
        if (count > 0) {
            icon.find('.reg-recovery-icon__count').text(count);
            icon.attr('title', count + ' xe đăng ký chưa vào danh sách — bấm để đồng bộ');
            icon.show();
        } else {
            icon.hide();
        }
    },

    Open: function () {
        var popup = $('#magnific-popup-large');
        popup.addClass('reg-recovery-popup');
        $(document).one('mfpClose', function () {
            popup.removeClass('reg-recovery-popup');
        });
        _magnific.OpenLargerPopup('Xe đăng ký chưa vào danh sách', '/RegistrationRecovery/Popup', {});
    },

    ReloadPopup: function () {
        $.ajax({
            url: '/RegistrationRecovery/Popup',
            type: 'post',
            success: function (result) {
                $('#magnific-popup-large .magnific-body').html(result);
            }
        });
    },

    Push: function () {
        var ids = $('.reg-recovery-check:checked').map(function () { return $(this).val(); }).get();
        if (ids.length === 0) {
            _msgalert.error('Vui lòng chọn ít nhất một xe để đồng bộ.');
            return;
        }

        var button = $('#reg-recovery-push');
        button.prop('disabled', true).text('Đang đồng bộ…');
        $.ajax({
            url: '/RegistrationRecovery/Push',
            type: 'post',
            traditional: true,
            data: { ids: ids },
            timeout: 45000,
            success: function (result) {
                if (result.status === 0) {
                    _msgalert.success(result.msg);
                } else {
                    _msgalert.error(result.msg);
                }

                _registration_recovery.SetCount(result.remaining || 0);
                if (result.remaining > 0) {
                    _registration_recovery.ReloadPopup();
                } else {
                    $.magnificPopup.close();
                }

                // Chờ SignalR chèn dòng mới xong rồi tải lại để danh sách đúng thứ tự, không lặp dòng
                if (result.pushed > 0) {
                    setTimeout(function () {
                        if (typeof _cartofactory !== 'undefined' && typeof _cartofactory.ListCartoFactory === 'function') {
                            _cartofactory.ListCartoFactory();
                        }
                        // Sau cut-off xe vào màn đăng ký online
                        if (typeof _registeredvehicle !== 'undefined' && typeof _registeredvehicle.loaddata === 'function') {
                            _registeredvehicle.loaddata();
                        }
                    }, 1500);
                }
            },
            error: function (xhr, status) {
                if (status === 'timeout') {
                    _msgalert.error('Đồng bộ quá lâu — kiểm tra lại danh sách hoặc thử lại.');
                } else {
                    _msgalert.error('Lỗi kết nối, vui lòng thử lại.');
                }
            },
            complete: function () {
                var $btn = $('#reg-recovery-push');
                if ($btn.length) $btn.prop('disabled', false).text('Đồng bộ vào danh sách');
            }
        });
    }
};

$(document).on('change', '#reg-recovery-check-all', function () {
    $('.reg-recovery-check').prop('checked', $(this).is(':checked'));
});
