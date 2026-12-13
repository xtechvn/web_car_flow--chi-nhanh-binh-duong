var _login = {
    Token: '',
    DotText:'',
    OnLoggingText: '<i class="fa fa-sign-in"></i>Đang đăng nhập',
    LoginSucess: false,
    Initialization: function () {
        $('#user-name').keyup(function (e) {
            $('#validate-username').html('')
            $('#validate-general').html('')
        });
        $('#password').keyup(function (e) {
            $('#validate-password').html('')
            $('#validate-general').html('')
            if (e.key === 'Enter') _login.Login();
        });
        $('.btn-login').off('click').on('click', function (e) {
            e.preventDefault();
            _login.Login();
        });
        $('#form-login').off('submit').on('submit', function (e) {
            e.preventDefault();
            _login.Login();
        });
    },

    Login: function () {
        _login.LoginSucess = false;
        _login.DotText = '';
        _login.LoopDisplayLoading()
        $('.btn-login').attr('disabled', true);
        var model = {
            UserName: $('#user-name').val(),
            Password: $('#password').val(),
            RememberMe: false,
            ReturnUrl: $('#form-login').attr('data-url')
        }
        if ($('#remember-me').is(":checked")) {
            model.RememberMe=true
        }
        if (model.UserName == undefined || model.UserName.trim() == '') {
            $('#validate-username').html('Tài khoản không được để trống, vui lòng thử lại')
            _login.LoginSucess = true
            return false;
        }
        if (model.Password == undefined || model.Password.trim() == '') {
            $('#validate-password').html('Mật khẩu không được để trống, vui lòng thử lại')
            _login.LoginSucess = true
            return false;
        }
        $.ajax({
            url: "ConfirmLogin",
            type: "post",
            data: { model: model },
            timeout: 60000,
            success: function (result) {
                _login.LoginSucess = true
                $('.btn-login').removeAttr('disabled');
                if (result != undefined && result.status == 0) {
                    window.location.href = result.direct;
                }
                else {
                    $('#validate-general').html(result.msg || 'Đăng nhập không thành công');
                    $('.img_loading_summit').remove()

                }

            },
            error: function () {
                _login.LoginSucess = true;
                $('.btn-login').removeAttr('disabled');
                $('#validate-general').html('Không kết nối được máy chủ / database. Vui lòng thử lại.');
            }
        });
    },
    LoopDisplayLoading: function () {
        setTimeout(function () {
            if (_login.DotText.trim() == '...') _login.DotText = ''
            $('.btn-login').html(_login.OnLoggingText + _login.DotText)
            _login.DotText = _login.DotText + '.'
            if (!_login.LoginSucess) _login.LoopDisplayLoading()
            else {
                $('.btn-login').html('<i class="fa fa-sign-in"></i>Đăng nhập');
                $('.btn-login').attr('disabled', false);
            }
        }, 1000)
    },

}
